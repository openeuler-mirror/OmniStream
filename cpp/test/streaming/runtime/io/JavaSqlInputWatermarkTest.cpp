/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */
// Description: Java SQL rows must reach native operators before their following watermark.

#include <gtest/gtest.h>
#include "core/utils/threads/CompletableFutureV2.h"
#include "runtime/checkpoint/channel/ChannelStateWriter.h"
#include "streaming/runtime/io/OmniAbstractStreamTaskNetworkInput.h"
#include "runtime/io/checkpointing/MockClasses.h"
#include "runtime/metrics/SystemClock.h"

namespace {

class NoCheckpointHandler : public omnistream::CheckpointBarrierHandler {
public:
    NoCheckpointHandler() : CheckpointBarrierHandler(nullptr, omnistream::SystemClock::GetInstance(), false) {}
    void ProcessBarrier(const CheckpointBarrier&, const omnistream::InputChannelInfo&, bool) override {}
    void ProcessBarrierAnnouncement(const CheckpointBarrier&, int, const omnistream::InputChannelInfo&) override {}
    void ProcessCancellationBarrier(
        const omnistream::CancelCheckpointMarker&, const omnistream::InputChannelInfo&) override {}
    void ProcessEndOfPartition(const omnistream::InputChannelInfo&) override {}
    int64_t GetLatestCheckpointId() const override { return -1; }
    bool IsCheckpointPending() const override { return false; }
};

class JavaSqlInput : public omnistream::OmniAbstractStreamTaskNetworkInput {
public:
    JavaSqlInput(const std::shared_ptr<omnistream::CheckpointedInputGate>& gate, std::vector<long>& channels)
        : OmniAbstractStreamTaskNetworkInput(0, gate, 1, new BinaryRowDataSerializer(1, {"BIGINT"}), channels, -1) {}

    void accept(StreamElement* element, OmniDataOutput* output, int channel = 0)
    {
        omnistream::InputChannelInfo info(0, channel);
        (*recordDeserializers)[info.getComplexId()] =
            std::make_unique<omnistream::datastream::RecordDeserializer>();
        MemorySegment segment(16);
        omnistream::datastream::NetworkBuffer parent(&segment, std::make_shared<omnistream::DummyBufferRecycler>());
        omnistream::datastream::ReadOnlySlicedNetworkBuffer buffer(&parent, 0, 0);
        omnistream::BufferOrEvent incoming(&buffer, info);
        processBufferForDataStreamAndSQLFromOriginal(&incoming);
        deserializationDelegate_->setInstance(element);
        processFullRecordForSQLFromOriginal(output);
    }
};

class OrderedOutput : public omnistream::OmniPushingAsyncDataInput::OmniDataOutput {
public:
    std::vector<std::string> events;
    std::vector<std::unique_ptr<omnistream::VectorBatch>> batches;
    void emitRecord(StreamRecord* value) override
    {
        std::unique_ptr<StreamRecord> record(value);
        batches.emplace_back(static_cast<omnistream::VectorBatch*>(record->getValue()));
        events.emplace_back("record");
    }
    void emitWatermark(Watermark* value) override { events.push_back(std::to_string(value->getTimestamp())); }
    void emitWatermarkStatus(WatermarkStatus* value) override
    {
        events.emplace_back(value->IsIdle() ? "idle" : "active");
    }
};

TEST(JavaSqlInputWatermarkTest, PreservesFloatValuesAndDecimalMetadata)
{
    auto source = std::make_shared<SingleChannelDummyInputGate>(0);
    source->initializeInputFormat(omnistream::InputFormat::FLINK_ROW);
    auto gate = std::make_shared<omnistream::CheckpointedInputGate>(
        source, std::make_shared<NoCheckpointHandler>(), nullptr, nullptr);
    std::vector<long> channels;
    JavaSqlInput input(gate, channels);
    std::unique_ptr<BinaryRowData> row(BinaryRowData::createBinaryRowDataWithMem(5));
    row->setFloat(0, -1.25f);
    row->setLong(1, 1234);
    row->setNullAt(2);
    row->setDouble(3, -1.125);
    row->setNullAt(4);
    std::unique_ptr<omnistream::VectorBatch> batch(
        input.createOutputBatch({row.get()}, {"FLOAT", "DECIMAL(10, 2)", "DECIMAL(25, 6)", "DOUBLE", "DOUBLE"}));
    EXPECT_DOUBLE_EQ(batch->GetValueAt<double>(0, 0), -1.25);
    EXPECT_EQ(batch->GetValueAt<int64_t>(1, 0), 1234);
    EXPECT_TRUE(batch->Get(2)->IsNull(0));
    EXPECT_DOUBLE_EQ(batch->GetValueAt<double>(3, 0), -1.125);
    EXPECT_TRUE(batch->Get(4)->IsNull(0));
    auto small = std::dynamic_pointer_cast<omniruntime::type::Decimal64DataType>(batch->Get(1)->GetDataType());
    auto large = std::dynamic_pointer_cast<omniruntime::type::Decimal128DataType>(batch->Get(2)->GetDataType());
    ASSERT_NE(small, nullptr);
    ASSERT_NE(large, nullptr);
    EXPECT_EQ(small->GetPrecision(), 10);
    EXPECT_EQ(small->GetScale(), 2);
    EXPECT_EQ(large->GetPrecision(), 25);
    EXPECT_EQ(large->GetScale(), 6);
    input.close();
}

TEST(JavaSqlInputWatermarkTest, FlushesPartialBatchBeforeWatermarkAndDoesNotDuplicateIt)
{
    auto source = std::make_shared<SingleChannelDummyInputGate>(0);
    auto handler = std::make_shared<NoCheckpointHandler>();
    source->initializeInputFormat(omnistream::InputFormat::FLINK_ROW);
    auto gate = std::make_shared<omnistream::CheckpointedInputGate>(source, handler, nullptr, nullptr);
    std::vector<long> channels;
    JavaSqlInput input(gate, channels);
    OrderedOutput output;
    auto row = std::unique_ptr<BinaryRowData>(BinaryRowData::createBinaryRowDataWithMem(1));
    row->setLong(0, 42);
    StreamRecord record(row.get());
    input.accept(&record, &output);
    EXPECT_TRUE(output.events.empty());
    Watermark watermark(999);
    input.accept(&watermark, &output);
    ASSERT_EQ(output.events, (std::vector<std::string>{"record", "999"}));
    ASSERT_EQ(output.batches.size(), 1);
    ASSERT_EQ(output.batches[0]->GetRowCount(), 1);
    EXPECT_EQ(static_cast<omniruntime::vec::Vector<int64_t>*>(output.batches[0]->Get(0))->GetValue(0), 42);
    input.accept(&watermark, &output);
    EXPECT_EQ(output.batches.size(), 1);
    EXPECT_EQ(output.events.back(), "999");
    input.close();
}

std::shared_ptr<MultiChannelDummyInputGate> makeTwoChannelGate()
{
    auto source = std::make_shared<MultiChannelDummyInputGate>();
    // The shared checkpoint mock initializes both base InputChannel indices to zero.
    source->getChannel(1)->getChannelInfo().setInputChannelIdx(1);
    return source;
}

TEST(JavaSqlInputWatermarkTest, WaitsForBothJavaChannelsBeforeAdvancingWatermark)
{
    auto source = makeTwoChannelGate();
    auto handler = std::make_shared<NoCheckpointHandler>();
    source->initializeInputFormat(omnistream::InputFormat::FLINK_ROW);
    auto gate = std::make_shared<omnistream::CheckpointedInputGate>(source, handler, nullptr, nullptr);
    std::vector<long> channels;
    JavaSqlInput input(gate, channels);
    OrderedOutput output;
    auto row = std::unique_ptr<BinaryRowData>(BinaryRowData::createBinaryRowDataWithMem(1));
    row->setLong(0, 42);
    StreamRecord record(row.get());
    input.accept(&record, &output, 0);
    Watermark watermark(999);
    input.accept(&watermark, &output, 0);
    EXPECT_EQ(output.events, (std::vector<std::string>{"record"}));
    input.accept(&record, &output, 1);
    input.accept(&watermark, &output, 1);
    EXPECT_EQ(output.events, (std::vector<std::string>{"record", "record", "999"}));
    EXPECT_EQ(output.batches.size(), 2);
    input.close();
}

TEST(JavaSqlInputWatermarkTest, FlushesRowsBeforeCombiningChannelIdleAndActiveStatus)
{
    auto source = makeTwoChannelGate();
    auto handler = std::make_shared<NoCheckpointHandler>();
    source->initializeInputFormat(omnistream::InputFormat::FLINK_ROW);
    auto gate = std::make_shared<omnistream::CheckpointedInputGate>(source, handler, nullptr, nullptr);
    std::vector<long> channels;
    JavaSqlInput input(gate, channels);
    OrderedOutput output;
    auto row = std::unique_ptr<BinaryRowData>(BinaryRowData::createBinaryRowDataWithMem(1));
    row->setLong(0, 42);
    StreamRecord record(row.get());
    input.accept(&record, &output, 0);
    input.accept(WatermarkStatus::idle(), &output, 0);
    EXPECT_EQ(output.events, (std::vector<std::string>{"record"}));
    input.accept(WatermarkStatus::idle(), &output, 1);
    EXPECT_EQ(output.events, (std::vector<std::string>{"record", "idle"}));
    input.accept(WatermarkStatus::active(), &output, 0);
    EXPECT_EQ(output.events, (std::vector<std::string>{"record", "idle", "active"}));
    input.close();
}

} // namespace
