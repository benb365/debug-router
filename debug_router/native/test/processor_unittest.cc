// Copyright 2026 The Lynx Authors. All rights reserved.
// Licensed under the Apache License Version 2.0 that can be found in the
// LICENSE file in the root directory of this source tree.

#include "debug_router/native/processor/processor.h"

#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "json/reader.h"

namespace debugrouter {
namespace processor {
namespace {

constexpr char kSessionInit[] =
    R"({"event":"Initialize","data":101,"connector_version":"connector_1_0"})";
constexpr char kCreateSession[] = R"({
  "event":"Customized","data":{"type":"CreateSession","sender":1,
  "data":{"client_id":101,"target_id":7,"request_id":"request-42"}}
})";

class MockTransceiver final : public core::MessageTransceiver {
 public:
  explicit MockTransceiver(std::string room_id)
      : room_id_(std::move(room_id)) {}

  bool Connect(const std::string &) override { return false; }
  void Disconnect() override {}
  void Send(const std::string &data) override { sent_messages.push_back(data); }
  std::string GetRoomId() const override { return room_id_; }
  core::ConnectionType GetType() override {
    return core::ConnectionType::kWebSocket;
  }

  std::vector<std::string> sent_messages;

 private:
  std::string room_id_;
};

class MockMessageHandler final : public MessageHandler {
 public:
  std::unordered_map<std::string, std::string> GetClientInfo() override {
    return {{"App", "DemoApp"}};
  }

  std::unordered_map<int, std::string> GetTargetList() override {
    return {{7, R"({"type":"LynxView","url":"https://example.com/app"})"}};
  }

  CreateSessionResult CreateSession(const core::MessageTransceiverPtr &source,
                                    int32_t target_id) override {
    create_source = source;
    create_target = target_id;
    return create_result;
  }

  void OnMessage(const core::MessageTransceiverPtr &source,
                 const std::string &type, int target_id,
                 const std::string &message) override {
    message_source = source;
    message_type = type;
    message_target = target_id;
    message_body = message;
  }

  void OnSessionMessage(const core::MessageTransceiverPtr &source,
                        const std::string &type, int32_t session_id,
                        const std::string &message) override {
    session_source = source;
    session_type = type;
    session_id_ = session_id;
    session_body = message;
  }

  void DestroySession(const core::MessageTransceiverPtr &source,
                      int32_t session_id) override {
    destroy_source = source;
    destroyed_session_id = session_id;
  }

  void OpenCard(const std::string &) override {}
  void ChangeRoomServer(const std::string &, const std::string &) override {}
  void ReportError(const std::string &) override {}

  std::string HandleAppAction(const std::string &,
                              const std::string &) override {
    return R"({"handled":true})";
  }

  core::MessageTransceiverPtr message_source;
  std::string message_type;
  int32_t message_target = -1;
  std::string message_body;
  core::MessageTransceiverPtr create_source;
  core::MessageTransceiverPtr session_source;
  core::MessageTransceiverPtr destroy_source;
  std::string session_type;
  std::string session_body;
  int32_t session_id_ = -1;
  int32_t destroyed_session_id = -1;
  int32_t create_target = -1;
  CreateSessionResult create_result{17, std::nullopt, std::nullopt};
};

Json::Value ParseJson(const std::string &text) {
  Json::Value value;
  EXPECT_TRUE(Json::Reader().parse(text, value));
  return value;
}

TEST(ProcessorTest, IsolatesClientIdAndProtocolVersionPerConnection) {
  MockMessageHandler handler;
  auto conn_a = std::make_shared<MockTransceiver>("room-a");
  auto conn_b = std::make_shared<MockTransceiver>("room-b");
  Processor processor_a(conn_a, &handler);
  Processor processor_b(conn_b, &handler);

  processor_a.Process(
      R"({
        "event": "Initialize",
        "data": 101,
        "connector_version": "connector_0_9"
      })");
  ASSERT_EQ(conn_a->sent_messages.size(), 1u);
  Json::Value reg_a = ParseJson(conn_a->sent_messages[0]);
  EXPECT_EQ(reg_a["event"].asString(), "Register");
  EXPECT_EQ(reg_a["data"]["id"].asUInt(), 101u);
  EXPECT_EQ(reg_a["data"]["sdk_version"].asString(), "debug-router-sdk_0_9");

  processor_b.Process(R"({"event":"Initialize","data":202})");
  ASSERT_EQ(conn_b->sent_messages.size(), 1u);
  Json::Value reg_b = ParseJson(conn_b->sent_messages[0]);
  EXPECT_EQ(reg_b["event"].asString(), "Register");
  EXPECT_EQ(reg_b["data"]["id"].asUInt(), 202u);
  EXPECT_FALSE(reg_b["data"].isMember("sdk_version"));

  const char *cdp_for_101 = R"({
    "event": "Customized",
    "data": {
      "type": "CDP",
      "sender": 1,
      "data": {"client_id": 101, "session_id": 7, "message": "{\"ping\":1}"}
    }
  })";
  processor_b.Process(cdp_for_101);
  EXPECT_EQ(handler.message_source, nullptr);

  processor_a.Process(cdp_for_101);
  EXPECT_EQ(handler.message_source, conn_a);
  EXPECT_EQ(handler.session_source, nullptr);

  Json::Value wrapped_a =
      ParseJson(processor_a.WrapCustomizedMessage("CDP", 7, "msg-a", 11));
  EXPECT_EQ(wrapped_a["event"].asString(), "Customized");
  EXPECT_EQ(wrapped_a["data"]["sender"].asUInt(), 101u);
  EXPECT_EQ(wrapped_a["data"]["data"]["client_id"].asUInt(), 101u);

  Json::Value wrapped_b =
      ParseJson(processor_b.WrapCustomizedMessage("CDP", 7, "msg-b", 12));
  EXPECT_EQ(wrapped_b["event"].asString(), "Customized");
  EXPECT_EQ(wrapped_b["data"]["sender"].asUInt(), 202u);
  EXPECT_EQ(wrapped_b["data"]["data"]["client_id"].asUInt(), 202u);
}

TEST(ProcessorTest, RoutesRoomTargetsAndRepliesToSourceConnection) {
  MockMessageHandler handler;
  auto conn_a = std::make_shared<MockTransceiver>("room-a");
  auto conn_b = std::make_shared<MockTransceiver>("");
  Processor processor_a(conn_a, &handler);
  Processor processor_b(conn_b, &handler);

  processor_a.Process(kSessionInit);
  processor_b.Process(R"({"event":"Initialize","data":202})");
  conn_a->sent_messages.clear();
  conn_b->sent_messages.clear();

  processor_a.Process(R"({"event":"Registered"})");
  EXPECT_TRUE(conn_b->sent_messages.empty());
  processor_b.Process(R"({"event":"Registered"})");
  ASSERT_EQ(conn_a->sent_messages.size(), 1u);
  ASSERT_EQ(conn_b->sent_messages.size(), 1u);
  Json::Value join_a = ParseJson(conn_a->sent_messages[0]);
  Json::Value join_b = ParseJson(conn_b->sent_messages[0]);
  EXPECT_EQ(join_a["event"].asString(), "JoinRoom");
  EXPECT_EQ(join_a["data"].asString(), "room-a");
  EXPECT_EQ(join_b["event"].asString(), "JoinRoom");
  EXPECT_EQ(join_b["data"].asString(), "");

  conn_a->sent_messages.clear();
  conn_b->sent_messages.clear();

  processor_a.Process(
      R"({"event":"RoomJoined","data":{"id":101,"room":"room-a"}})");
  ASSERT_EQ(conn_a->sent_messages.size(), 1u);
  EXPECT_TRUE(conn_b->sent_messages.empty());
  Json::Value list_a = ParseJson(conn_a->sent_messages[0]);
  EXPECT_EQ(list_a["event"].asString(), "Customized");
  EXPECT_EQ(list_a["data"]["type"].asString(), "SessionList");
  EXPECT_EQ(list_a["data"]["sender"].asUInt(), 101u);
  EXPECT_EQ(list_a["data"]["data"][0]["target_id"], Json::Value(7));
  EXPECT_EQ(list_a["data"]["data"][0]["session_id"], Json::Value(7));

  processor_b.FlushTargetList();
  ASSERT_EQ(conn_b->sent_messages.size(), 1u);
  const auto list_b = ParseJson(conn_b->sent_messages[0]);
  EXPECT_EQ(list_b["data"]["data"][0]["session_id"], Json::Value(7));
  EXPECT_FALSE(list_b["data"]["data"][0].isMember("target_id"));
  conn_b->sent_messages.clear();

  conn_a->sent_messages.clear();

  processor_a.Process(
      R"({
        "event": "ChangeRoomServer",
        "data": {
          "id": 101,
          "room": "room-next",
          "url": "ws://127.0.0.1:9000/ws"
        }
      })");

  ASSERT_EQ(conn_a->sent_messages.size(), 1u);
  EXPECT_TRUE(conn_b->sent_messages.empty());
  Json::Value ack = ParseJson(conn_a->sent_messages[0]);
  EXPECT_EQ(ack["event"].asString(), "ChangeRoomServerAck");
  EXPECT_EQ(ack["data"].asUInt(), 101u);

  conn_a->sent_messages.clear();
  processor_b.Process(
      R"({
        "event": "Customized",
        "data": {
          "type": "App",
          "sender": 77,
          "data": {
            "client_id": 202,
            "message": {"id": 55, "method": "Demo.Echo", "params": {}}
          }
        }
      })");

  EXPECT_TRUE(conn_a->sent_messages.empty());
  ASSERT_EQ(conn_b->sent_messages.size(), 1u);
  Json::Value app_reply = ParseJson(conn_b->sent_messages[0]);
  EXPECT_EQ(app_reply["event"].asString(), "Customized");
  EXPECT_EQ(app_reply["data"]["type"].asString(), "App");
  EXPECT_EQ(app_reply["data"]["data"]["client_id"].asUInt(), 202u);
}

TEST(ProcessorTest, RepliesToCreateSessionWithHandlerResult) {
  MockMessageHandler handler;
  auto conn = std::make_shared<MockTransceiver>("");
  Processor processor(conn, &handler);
  processor.Process(kSessionInit);
  conn->sent_messages.clear();

  processor.Process(kCreateSession);
  ASSERT_EQ(conn->sent_messages.size(), 1u);
  EXPECT_EQ(handler.create_source, conn);
  EXPECT_EQ(handler.create_target, 7);
  const auto reply = ParseJson(conn->sent_messages.front());
  EXPECT_EQ(reply["event"], "Customized");
  EXPECT_EQ(reply["data"]["type"], "SessionCreated");
  EXPECT_EQ(reply["data"]["sender"].asUInt(), 101u);
  const auto &success = reply["data"]["data"];
  EXPECT_EQ(success["client_id"].asUInt(), 101u);
  EXPECT_EQ(success["target_id"], Json::Value(7));
  EXPECT_EQ(success["session_id"], Json::Value(17));
  EXPECT_EQ(success["request_id"], "request-42");
  EXPECT_FALSE(success.isMember("error"));

  handler.create_result = {-1, -1, "create session rejected"};
  processor.Process(kCreateSession);
  ASSERT_EQ(conn->sent_messages.size(), 2u);
  const auto failure = ParseJson(conn->sent_messages.back())["data"];
  EXPECT_EQ(failure["type"], "SessionCreated");
  EXPECT_EQ(failure["data"]["session_id"], Json::Value(-1));
  EXPECT_EQ(failure["data"]["request_id"], "request-42");
  EXPECT_EQ(failure["data"]["error"]["code"], Json::Value(-1));
  EXPECT_EQ(failure["data"]["error"]["message"], "create session rejected");
}

TEST(ProcessorTest, RepliesToCreateSessionWithoutMessageHandler) {
  auto conn = std::make_shared<MockTransceiver>("");
  Processor processor(conn, nullptr);
  processor.Process(kSessionInit);
  processor.Process(kCreateSession);
  ASSERT_EQ(conn->sent_messages.size(), 1u);
  const auto reply = ParseJson(conn->sent_messages.front())["data"];
  EXPECT_EQ(reply["type"], "SessionCreated");
  EXPECT_EQ(reply["data"]["session_id"], Json::Value(-1));
  EXPECT_EQ(reply["data"]["error"]["code"], Json::Value(-1));
  EXPECT_EQ(reply["data"]["error"]["message"], "message handler unavailable");
}

TEST(ProcessorTest, IgnoresCreateSessionForLegacyOrDifferentClient) {
  for (
      const char *init :
      {R"({"event":"Initialize","data":101})",
       R"({"event":"Initialize","data":101,"connector_version":"connector_0_9"})",
       R"({"event":"Initialize","data":202,"connector_version":"connector_1_0"})"}) {
    SCOPED_TRACE(init);
    MockMessageHandler handler;
    auto conn = std::make_shared<MockTransceiver>("");
    Processor processor(conn, &handler);
    processor.Process(init);
    conn->sent_messages.clear();
    processor.Process(kCreateSession);
    EXPECT_EQ(handler.create_source, nullptr);
    EXPECT_EQ(handler.message_source, nullptr);
    EXPECT_TRUE(conn->sent_messages.empty());
  }
}

TEST(ProcessorTest, IgnoresOtherSessionControlMessages) {
  MockMessageHandler handler;
  auto conn = std::make_shared<MockTransceiver>("");
  Processor processor(conn, &handler);
  processor.Process(kSessionInit);
  conn->sent_messages.clear();
  auto message = ParseJson(kCreateSession);
  message["data"]["data"]["session_id"] = 17;
  for (const char *type : {"SessionCreated", "SessionDestroyed"}) {
    message["data"]["type"] = type;
    processor.Process(message.toStyledString());
  }
  EXPECT_EQ(handler.create_source, nullptr);
  EXPECT_EQ(handler.message_source, nullptr);
  EXPECT_EQ(handler.session_source, nullptr);
  EXPECT_EQ(handler.destroy_source, nullptr);
  EXPECT_TRUE(conn->sent_messages.empty());
}

TEST(ProcessorTest, RoutesCdpByProtocolVersionAndExtensionKey) {
  MockMessageHandler handler;
  auto conn = std::make_shared<MockTransceiver>("");
  Processor processor(conn, &handler);
  processor.Process(kSessionInit);
  processor.Process(R"({"event":"Customized","data":{"type":"CDP",
    "sender":101,"data":{"client_id":101,"session_id":17,"message":"command"}}})");
  EXPECT_EQ(handler.session_source, conn);
  EXPECT_EQ(handler.session_type, "CDP");
  EXPECT_EQ(handler.session_id_, 17);
  EXPECT_EQ(handler.session_body, "command");
  EXPECT_EQ(handler.message_source, nullptr);
  processor.Process(R"({"event":"Customized","data":{"type":"xdb_jsb",
    "sender":101,"data":{"client_id":101,"session_id":19,"message":"session"}}})");
  EXPECT_EQ(handler.session_source, conn);
  EXPECT_EQ(handler.session_type, "xdb_jsb");
  EXPECT_EQ(handler.session_id_, 19);
  EXPECT_EQ(handler.session_body, "session");
  EXPECT_EQ(handler.message_source, nullptr);

  handler.session_source.reset();
  processor.Process(R"({"event":"Customized","data":{"type":"xdb_jsb",
    "sender":101,"data":{"client_id":101,"target_id":23,"message":"target"}}})");
  EXPECT_EQ(handler.message_source, conn);
  EXPECT_EQ(handler.message_type, "xdb_jsb");
  EXPECT_EQ(handler.message_target, 23);
  EXPECT_EQ(handler.message_body, "target");
  EXPECT_EQ(handler.session_source, nullptr);

  handler.message_source.reset();
  processor.Process(R"({"event":"Customized","data":{"type":"xdb_jsb",
    "sender":101,"data":{"client_id":202,"session_id":31,"message":"wrong client"}}})");
  EXPECT_EQ(handler.session_source, nullptr);
  EXPECT_EQ(handler.message_source, nullptr);

  processor.Process(R"({"event":"Customized","data":{"type":"CDP",
    "sender":101,"data":{"client_id":202,"session_id":32,"message":"wrong client"}}})");
  EXPECT_EQ(handler.session_source, nullptr);
  EXPECT_EQ(handler.message_source, nullptr);

  auto legacy_conn = std::make_shared<MockTransceiver>("");
  Processor legacy(legacy_conn, &handler);
  legacy.Process(R"({"event":"Initialize","data":101})");
  legacy.Process(R"({"event":"Customized","data":{"type":"CDP",
    "sender":101,"data":{"client_id":101,"session_id":29,"message":"legacy"}}})");
  EXPECT_EQ(handler.message_source, legacy_conn);
  EXPECT_EQ(handler.message_target, 29);
  EXPECT_EQ(handler.message_body, "legacy");
  EXPECT_EQ(handler.session_source, nullptr);
}

TEST(ProcessorTest, DestroySessionValidatesClientAndSendsDestroyedEvent) {
  MockMessageHandler handler;
  auto conn = std::make_shared<MockTransceiver>("");
  Processor processor(conn, &handler);
  processor.Process(kSessionInit);
  processor.Process(R"({"event":"Customized","data":{"type":"DestroySession",
    "sender":1,"data":{"client_id":202,"session_id":17}}})");
  EXPECT_EQ(handler.destroy_source, nullptr);
  processor.Process(R"({"event":"Customized","data":{"type":"DestroySession",
    "sender":1,"data":{"client_id":101,"session_id":17}}})");
  EXPECT_EQ(handler.destroy_source, conn);
  EXPECT_EQ(handler.destroyed_session_id, 17);
  processor.SendSessionDestroyed(17);
  ASSERT_EQ(conn->sent_messages.size(), 2u);
  const auto destroyed = ParseJson(conn->sent_messages.back());
  EXPECT_EQ(destroyed["data"]["type"], "SessionDestroyed");
  EXPECT_EQ(destroyed["data"]["sender"], Json::Value(101));
  EXPECT_EQ(destroyed["data"]["data"]["client_id"], Json::Value(101));
  EXPECT_EQ(destroyed["data"]["data"]["session_id"], Json::Value(17));

  auto legacy_conn = std::make_shared<MockTransceiver>("");
  Processor legacy(legacy_conn, &handler);
  legacy.Process(R"({"event":"Initialize","data":101})");
  legacy_conn->sent_messages.clear();
  legacy.Process(R"({"event":"Customized","data":{"type":"DestroySession",
    "sender":1,"data":{"client_id":101,"session_id":17}}})");
  EXPECT_EQ(handler.destroy_source, conn);
  EXPECT_TRUE(legacy_conn->sent_messages.empty());
  legacy.SendSessionDestroyed(17);
  EXPECT_TRUE(legacy_conn->sent_messages.empty());
}

TEST(ProcessorTest, WrapCustomizedMessageSelectsTargetIdField) {
  MockMessageHandler handler;
  auto conn = std::make_shared<MockTransceiver>("");
  Processor processor(conn, &handler);
  processor.Process(kSessionInit);
  const auto session =
      ParseJson(processor.WrapCustomizedMessage("xdb_jsb", 9, "msg", 0));
  EXPECT_TRUE(session["data"]["data"].isMember("session_id"));
  EXPECT_FALSE(session["data"]["data"].isMember("target_id"));
  const auto target = ParseJson(
      processor.WrapCustomizedMessage("xdb_jsb", 9, "msg", 0, false, true));
  EXPECT_TRUE(target["data"]["data"].isMember("target_id"));
  EXPECT_FALSE(target["data"]["data"].isMember("session_id"));
}

}  // namespace
}  // namespace processor
}  // namespace debugrouter
