//
// Copyright (c) 2023-2026 Ivica Siladic, Bruno Iljazovic, Korina Simicevic
//
// Distributed under the Boost Software License, Version 1.0.
// (See accompanying file LICENSE or copy at http://www.boost.org/LICENSE_1_0.txt)
//

#include "test_common/message_exchange.hpp"
#include "test_common/packet_util.hpp"
#include "test_common/test_broker.hpp"
#include "test_common/test_stream.hpp"

#include <boost/mqtt5/mqtt_client.hpp>
#include <boost/mqtt5/types.hpp>

#include <boost/algorithm/string/join.hpp>
#include <boost/asio/bind_executor.hpp>
#include <boost/asio/bind_immediate_executor.hpp>
#include <boost/asio/deferred.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/execution/blocking.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/packaged_task.hpp>
#include <boost/asio/require.hpp>
#include <boost/test/unit_test.hpp>

#include <cstdint>
#include <future>
#include <string>
#include <vector>

using namespace boost::mqtt5;

BOOST_AUTO_TEST_SUITE(receive_publish/*, *boost::unit_test::disabled()*/)

struct shared_test_data {
    error_code success {};
    error_code fail = asio::error::not_connected;

    const std::string connect = encoders::encode_connect(
        "", std::nullopt, std::nullopt, 60, false, test::dflt_cprops, std::nullopt
    );
    const std::string connack = encoders::encode_connack(
        true, reason_codes::success.value(), {}
    );

    const std::string topic = "topic";
    const std::string payload = "payload";

    const std::string publish_qos0 = encoders::encode_publish(
        0, topic, payload, qos_e::at_most_once, retain_e::no, dup_e::no, {}
    );
    const std::string publish_qos1 = encoders::encode_publish(
        1, topic, payload, qos_e::at_least_once, retain_e::no, dup_e::no, {}
    );
    const std::string publish_qos2 = encoders::encode_publish(
        1, topic, payload, qos_e::exactly_once, retain_e::no, dup_e::no, {}
    );

    const std::string puback = encoders::encode_puback(1, uint8_t(0x00), {});

    const std::string pubrec = encoders::encode_pubrec(1, uint8_t(0x00), {});
    const std::string pubrel = encoders::encode_pubrel(1, uint8_t(0x00), {});
    const std::string pubcomp = encoders::encode_pubcomp(1, uint8_t(0x00), {});
};

using test::after;
using namespace std::chrono_literals;

void run_test(
    test::msg_exchange broker_side, connect_props cprops = {}
) {
    constexpr int expected_handlers_called = 1;
    int handlers_called = 0;

    asio::io_context ioc;
    auto executor = ioc.get_executor();
    auto& broker = asio::make_service<test::test_broker>(
        ioc, executor, std::move(broker_side)
    );

    using client_type = mqtt_client<test::test_stream>;
    client_type c(executor);
    c.brokers("127.0.0.1,127.0.0.1") // to avoid reconnect backoff
        .connect_properties(cprops)
        .async_run(asio::detached);

    c.async_receive([&handlers_called, &c](
            error_code ec, std::string rec_topic, std::string rec_payload, publish_props
        ){
            ++handlers_called;
            auto data = shared_test_data();
            BOOST_TEST(!ec);
            BOOST_TEST(data.topic == rec_topic);
            BOOST_TEST(data.payload == rec_payload);
            c.cancel();
        }
    );

    broker.run(ioc);
    BOOST_TEST(handlers_called == expected_handlers_called);
    BOOST_TEST(broker.received_all_expected());
}
 
BOOST_FIXTURE_TEST_CASE(receive_publish_qos0, shared_test_data) {
    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos0, after(30ms));

    run_test(std::move(broker_side));
}

BOOST_FIXTURE_TEST_CASE(receive_publish_qos1, shared_test_data) {
    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos1, after(30ms))
        .expect(puback)
            .complete_with(success, after(1ms));

    run_test(std::move(broker_side));
}

BOOST_FIXTURE_TEST_CASE(receive_publish_qos2, shared_test_data) {
    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos2, after(30ms))
        .expect(pubrec)
            .complete_with(success, after(1ms))
        .reply_with(pubrel, after(2ms))
            .expect(pubcomp)
        .complete_with(success, after(1ms));

    run_test(std::move(broker_side));
}

BOOST_FIXTURE_TEST_CASE(receive_publish_qos2_with_retain, shared_test_data) {
    auto retained = encoders::encode_publish(
        1, topic, payload, qos_e::exactly_once, retain_e::yes, dup_e::no, {}
    );
    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(retained, after(30ms))
        .expect(pubrec)
            .complete_with(success, after(1ms))
            .reply_with(pubrel, after(2ms))
        .expect(pubcomp)
            .complete_with(success, after(12ms));

    asio::io_context ioc;
    auto& broker = asio::make_service<test::test_broker>(
        ioc, ioc.get_executor(), std::move(broker_side)
    );
    mqtt_client<test::test_stream> c(ioc);
    c.brokers("127.0.0.1").async_run(asio::detached);

    int handlers_called = 0;
    c.async_receive_with_retain([&](
        error_code ec, std::string t, std::string p, publish_props, retain_e retain
    ) {
        ++handlers_called;
        BOOST_TEST(!ec);
        BOOST_TEST(t == topic);
        BOOST_TEST(p == payload);
        BOOST_CHECK(retain == retain_e::yes);
    });

    // The broker sees PUBCOMP at 32ms, but its write completes at 44ms.
    test::test_timer pending(ioc.get_executor(), 43ms);
    pending.async_wait([&](error_code ec) {
        BOOST_REQUIRE(!ec);
        BOOST_REQUIRE(broker.received_all_expected());
        BOOST_TEST(handlers_called == 0);
    });

    test::test_timer finish(ioc.get_executor(), 60ms);
    finish.async_wait([&](error_code) { c.cancel(); });
    broker.run(ioc);
    BOOST_TEST(handlers_called == 1);
}

BOOST_FIXTURE_TEST_CASE(receive_with_and_without_retain, shared_test_data) {
    auto retained = encoders::encode_publish(
        0, topic, "first", qos_e::at_most_once, retain_e::yes, dup_e::no, {}
    );
    auto duplicate = encoders::encode_publish(
        1, topic, "last", qos_e::at_least_once, retain_e::no, dup_e::yes, {}
    );
    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(retained, publish_qos0, duplicate, after(30ms))
        .expect(puback)
            .complete_with(success, after(1ms));

    asio::io_context ioc;
    auto& broker = asio::make_service<test::test_broker>(
        ioc, ioc.get_executor(), std::move(broker_side)
    );
    mqtt_client<test::test_stream> c(ioc);
    c.brokers("127.0.0.1").async_run(asio::detached);

    int handlers_called = 0;
    c.async_receive_with_retain([&](
        error_code ec, std::string, std::string p, publish_props, retain_e retain
    ) {
        ++handlers_called;
        BOOST_TEST(!ec);
        BOOST_TEST(p == "first");
        BOOST_CHECK(retain == retain_e::yes);
    });

    c.async_receive([&](error_code ec, std::string, std::string p, publish_props) {
        ++handlers_called;
        BOOST_TEST(!ec);
        BOOST_TEST(p == payload);
    });

    c.async_receive_with_retain([&](
        error_code ec, std::string, std::string p, publish_props, retain_e retain
    ) {
        ++handlers_called;
        BOOST_TEST(!ec);
        BOOST_TEST(p == "last");
        BOOST_CHECK(retain == retain_e::no);
        c.cancel();
    });

    broker.run(ioc);
    BOOST_TEST(handlers_called == 3);
    BOOST_TEST(broker.received_all_expected());
}

void check_receive_order(bool with_retain) {
    shared_test_data data;
    auto retained = encoders::encode_publish(
        1, data.topic, "second", qos_e::at_least_once, retain_e::yes, dup_e::no, {}
    );
    test::msg_exchange broker_side;
    broker_side
        .expect(data.connect)
            .complete_with(data.success, after(0ms))
            .reply_with(data.connack, after(0ms))
        .send(data.publish_qos0, retained, after(30ms))
        .expect(data.puback)
            .complete_with(data.success, after(0ms));

    asio::io_context client_ctx, handler_ctx;
    auto& broker = asio::make_service<test::test_broker>(
        client_ctx, client_ctx.get_executor(), std::move(broker_side)
    );
    mqtt_client<test::test_stream> c(client_ctx);
    c.brokers("127.0.0.1").async_run(asio::detached);

    auto ex = asio::require(handler_ctx.get_executor(), asio::execution::blocking.never);
    int handlers_called = 0;
    auto receive = [&](int position) {
        auto handler = asio::bind_executor(ex, [&, position](
            error_code ec, std::string, std::string p, publish_props,
            retain_e retain = retain_e::no
        ) {
            ++handlers_called;
            BOOST_TEST(ex.running_in_this_thread());
            BOOST_TEST(!ec);
            BOOST_TEST(handlers_called == position);
            BOOST_TEST(p == (position == 1 ? data.payload : "second"));
            if (with_retain)
                BOOST_CHECK(retain == (position == 1 ? retain_e::no : retain_e::yes));
        });
        if (with_retain)
            c.async_receive_with_retain(std::move(handler));
        else
            c.async_receive(std::move(handler));
    };

    receive(1);
    test::test_timer timer(client_ctx.get_executor(), 50ms);
    timer.async_wait([&](error_code ec) {
        BOOST_REQUIRE(!ec);
        BOOST_REQUIRE(broker.received_all_expected());
        receive(2);
        c.cancel();
    });
    broker.run(client_ctx);
    BOOST_TEST(handlers_called == 0);

    // Drain the handler executor only once both completions are queued.
    handler_ctx.poll();
    BOOST_TEST(handlers_called == 2);
}

BOOST_AUTO_TEST_CASE(pending_then_buffered_receive_order) {
    check_receive_order(false);
}

BOOST_AUTO_TEST_CASE(pending_then_buffered_receive_with_retain_order) {
    check_receive_order(true);
}

void check_client_receive_order(bool with_retain) {
    shared_test_data data;
    auto publish = [&](uint16_t id, retain_e retain = retain_e::no) {
        return encoders::encode_publish(
            id, data.topic, std::to_string(id), qos_e::at_least_once, retain, dup_e::no, {}
        );
    };
    auto ack = [](uint16_t id) {
        return encoders::encode_puback(id, uint8_t(0), {});
    };
    test::msg_exchange broker_side;
    broker_side
        .expect(data.connect)
            .complete_with(data.success, after(0ms))
            .reply_with(data.connack, after(0ms))
        .send(data.publish_qos1, publish(2), publish(3), publish(4, retain_e::yes), after(30ms))
        .expect(data.puback)
            .complete_with(data.success, after(10ms))
        .expect(ack(2), ack(3), ack(4))
            .complete_with(data.success, after(10ms));

    asio::io_context ioc;
    auto ex = ioc.get_executor();
    auto& broker = asio::make_service<test::test_broker>(ioc, ex, std::move(broker_side));
    mqtt_client<test::test_stream> c(asio::require(ex, asio::execution::blocking.never));
    c.brokers("127.0.0.1").async_run(asio::detached);

    std::string order;
    auto receive = [&](int id) {
        auto handler = [&, id](
            error_code ec, std::string, std::string p, publish_props,
            retain_e retain = retain_e::no
        ) {
            BOOST_TEST(!ec);
            BOOST_TEST(p == std::to_string(id));
            order += p;
            if (with_retain)
                BOOST_CHECK(retain == (id == 4 ? retain_e::yes : retain_e::no));
        };
        if (with_retain)
            c.async_receive_with_retain(handler);
        else
            c.async_receive(handler);
    };

    c.async_receive(asio::detached);
    // PUBACKs 2-4 complete together. Start receive 4 from the inline
    // callback for 2 while the pending completion for 3 is still queued.
    c.async_receive(asio::bind_executor(ex, [&](error_code ec, auto, auto, auto) {
        BOOST_REQUIRE(!ec);
        receive(4);
    }));
    receive(3);

    test::test_timer finish(ex, 60ms);
    finish.async_wait([&](error_code) { c.cancel(); });
    broker.run(ioc);
    BOOST_TEST(broker.received_all_expected());
    BOOST_TEST(order == "34");
}

BOOST_AUTO_TEST_CASE(client_blocking_never_receive_order) {
    check_client_receive_order(false);
}

BOOST_AUTO_TEST_CASE(client_blocking_never_receive_with_retain_order) {
    check_client_receive_order(true);
}

enum class receive_state { stopped, pending, buffered };

void check_packaged_receive(receive_state state, bool with_retain) {
    shared_test_data data;
    test::msg_exchange broker_side;
    if (state != receive_state::stopped) {
        auto retained = encoders::encode_publish(
            1, data.topic, data.payload, qos_e::at_least_once, retain_e::yes, dup_e::no, {}
        );
        broker_side
            .expect(data.connect)
                .complete_with(data.success, after(0ms))
                .reply_with(data.connack, after(0ms))
            .send(retained, after(30ms))
            .expect(data.puback)
                .complete_with(data.success, after(0ms));
    }

    asio::io_context ioc;
    auto& broker = asio::make_service<test::test_broker>(
        ioc, ioc.get_executor(), std::move(broker_side)
    );
    mqtt_client<test::test_stream> c(ioc);
    if (state != receive_state::stopped)
        c.brokers("127.0.0.1").async_run(asio::detached);

    int handlers_called = 0;
    auto check = [&](
        error_code ec, std::string t, std::string p, publish_props,
        retain_e retain = retain_e::no
    ) {
        ++handlers_called;
        if (state == receive_state::stopped) {
            BOOST_TEST(ec == asio::error::operation_aborted);
            if (with_retain)
                BOOST_CHECK(retain == retain_e::no);
        }
        else {
            BOOST_TEST(!ec);
            BOOST_TEST(t == data.topic);
            BOOST_TEST(p == data.payload);
            if (with_retain)
                BOOST_CHECK(retain == retain_e::yes);
        }
    };

    auto receive = [&] {
        if (with_retain)
            return c.async_receive_with_retain(std::packaged_task<void (
                error_code, std::string, std::string, publish_props, retain_e
            )>(check));
        return c.async_receive(std::packaged_task<void (
            error_code, std::string, std::string, publish_props
        )>(check));
    };

    std::future<void> result;
    if (state != receive_state::buffered)
        result = receive();

    test::test_timer timer(ioc.get_executor(), 50ms);
    timer.async_wait([&](error_code ec) {
        BOOST_REQUIRE(!ec);
        BOOST_REQUIRE(broker.received_all_expected());
        if (state == receive_state::buffered)
            result = receive();
        c.cancel();
    });
    broker.run(ioc);

    BOOST_REQUIRE(result.valid());
    BOOST_REQUIRE(result.wait_for(0ms) == std::future_status::ready);
    result.get();
    BOOST_TEST(handlers_called == 1);
}

BOOST_AUTO_TEST_CASE(packaged_task_receive_stopped) {
    check_packaged_receive(receive_state::stopped, false);
}

BOOST_AUTO_TEST_CASE(packaged_task_receive_with_retain_stopped) {
    check_packaged_receive(receive_state::stopped, true);
}

BOOST_AUTO_TEST_CASE(packaged_task_receive_pending) {
    check_packaged_receive(receive_state::pending, false);
}

BOOST_AUTO_TEST_CASE(packaged_task_receive_with_retain_pending) {
    check_packaged_receive(receive_state::pending, true);
}

BOOST_AUTO_TEST_CASE(packaged_task_receive_buffered) {
    check_packaged_receive(receive_state::buffered, false);
}

BOOST_AUTO_TEST_CASE(packaged_task_receive_with_retain_buffered) {
    check_packaged_receive(receive_state::buffered, true);
}

BOOST_FIXTURE_TEST_CASE(buffered_receive_with_retain_immediate_executor, shared_test_data) {
    auto retained = encoders::encode_publish(
        1, topic, payload, qos_e::at_least_once, retain_e::yes, dup_e::no, {}
    );
    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(retained, after(30ms))
        .expect(puback)
            .complete_with(success, after(0ms));

    asio::io_context client_ctx, immediate_ctx;
    auto& broker = asio::make_service<test::test_broker>(
        client_ctx, client_ctx.get_executor(), std::move(broker_side)
    );
    mqtt_client<test::test_stream> c(client_ctx);
    c.brokers("127.0.0.1").async_run(asio::detached);

    int handlers_called = 0;
    auto handler = asio::bind_immediate_executor(
        immediate_ctx.get_executor(),
        [&](error_code ec, std::string t, std::string p, publish_props, retain_e retain) {
            ++handlers_called;
            BOOST_TEST(immediate_ctx.get_executor().running_in_this_thread());
            BOOST_TEST(!ec);
            BOOST_TEST(t == topic);
            BOOST_TEST(p == payload);
            BOOST_CHECK(retain == retain_e::yes);
        }
    );

    // Wait until PUBACK has completed and the PUBLISH is buffered.
    test::test_timer timer(client_ctx.get_executor(), 50ms);
    timer.async_wait([&](error_code ec) {
        BOOST_REQUIRE(!ec);
        BOOST_REQUIRE(broker.received_all_expected());
        c.async_receive_with_retain(std::move(handler));
        c.cancel();
    });
    broker.run(client_ctx);
    BOOST_TEST(handlers_called == 0);

    immediate_ctx.poll();
    BOOST_TEST(handlers_called == 1);
}

BOOST_FIXTURE_TEST_CASE(cancel_discards_buffered_publishes, shared_test_data) {
    auto retained = encoders::encode_publish(
        1, topic, payload, qos_e::at_least_once, retain_e::yes, dup_e::no, {}
    );
    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos0, retained, after(30ms))
        .expect(puback)
            .complete_with(success, after(0ms));

    asio::io_context ioc;
    auto& broker = asio::make_service<test::test_broker>(
        ioc, ioc.get_executor(), std::move(broker_side)
    );
    mqtt_client<test::test_stream> c(ioc);
    c.brokers("127.0.0.1").async_run(asio::detached);
    auto receive = c.async_receive(asio::deferred);
    auto receive_retained = c.async_receive_with_retain(asio::deferred);

    test::test_timer timer(ioc.get_executor(), 50ms);
    timer.async_wait([&](error_code) {
        BOOST_REQUIRE(broker.received_all_expected());
        c.cancel();
    });
    broker.run(ioc);
    ioc.restart();

    int handlers_called = 0;
    std::move(receive)([&](error_code ec, std::string t, std::string p, publish_props) {
        ++handlers_called;
        BOOST_TEST(ec == asio::error::operation_aborted);
        BOOST_TEST(t.empty());
        BOOST_TEST(p.empty());
    });
    std::move(receive_retained)([&](
        error_code ec, std::string t, std::string p, publish_props, retain_e retain
    ) {
        ++handlers_called;
        BOOST_TEST(ec == asio::error::operation_aborted);
        BOOST_TEST(t.empty());
        BOOST_TEST(p.empty());
        BOOST_CHECK(retain == retain_e::no);
    });

    ioc.run();
    BOOST_TEST(handlers_called == 2);
}

BOOST_FIXTURE_TEST_CASE(receive_publish_properties, shared_test_data) {
    constexpr int expected_handlers_called = 1;
    int handlers_called = 0;

    publish_props pprops;

    pprops[prop::payload_format_indicator] = uint8_t(0);
    pprops[prop::message_expiry_interval] = 102u;
    pprops[prop::content_type] = "content/type";
    pprops[prop::response_topic] = "response/topic";
    pprops[prop::correlation_data] = std::string {
        static_cast<char>(0x00), static_cast<char>(0x01), static_cast<char>(0xFF)
    };
    pprops[prop::subscription_identifier] = { 40, 41, 42 };
    pprops[prop::topic_alias] = uint16_t(103);
    pprops[prop::user_property] = { { "name1", "value1" }, { "name2", "value2 "} };

    auto publish = encoders::encode_publish(
        1, topic, payload,
        qos_e::at_most_once, retain_e::no, dup_e::no,
        pprops
    );

    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish, after(30ms));

    asio::io_context ioc;
    auto executor = ioc.get_executor();
    auto& broker = asio::make_service<test::test_broker>(
        ioc, executor, std::move(broker_side)
    );

    using client_type = mqtt_client<test::test_stream>;
    client_type c(executor);
    c.brokers("127.0.0.1")
        .async_run(asio::detached);

    c.async_receive([&handlers_called, &pprops, &c](
            error_code ec, std::string rec_topic, std::string rec_payload,
            publish_props rec_pprops
        ){
            ++handlers_called;
            auto data = shared_test_data();
            BOOST_TEST(!ec);
            BOOST_TEST(data.topic == rec_topic);
            BOOST_TEST(data.payload == rec_payload);
            BOOST_TEST(*pprops[prop::payload_format_indicator]
                == *rec_pprops[prop::payload_format_indicator]);
            BOOST_TEST(*pprops[prop::message_expiry_interval]
                == *rec_pprops[prop::message_expiry_interval]);
            BOOST_TEST(*pprops[prop::content_type]
                == *rec_pprops[prop::content_type]);
            BOOST_TEST(*pprops[prop::response_topic]
                == *rec_pprops[prop::response_topic]);
            BOOST_TEST(*pprops[prop::correlation_data]
                == *rec_pprops[prop::correlation_data]);
            BOOST_TEST(pprops[prop::subscription_identifier]
                == rec_pprops[prop::subscription_identifier]);
            BOOST_TEST(*pprops[prop::topic_alias]
                == *rec_pprops[prop::topic_alias]);
            BOOST_TEST(pprops[prop::user_property]
                == rec_pprops[prop::user_property]);
            c.cancel();
        }
    );

    broker.run(ioc);
    BOOST_TEST(handlers_called == expected_handlers_called);
    BOOST_TEST(broker.received_all_expected());
}


BOOST_FIXTURE_TEST_CASE(receive_malformed_publish, shared_test_data) {
    // packets
    auto malformed_publish = encoders::encode_publish(
        1, "malformed topic", "malformed payload",
        static_cast<qos_e>(0b11), retain_e::yes, dup_e::no, {}
    );

    auto disconnect = encoders::encode_disconnect(
        reason_codes::malformed_packet.value(),
        test::dprops_with_reason_string("Malformed PUBLISH received: QoS bits set to 0b11")
    );

    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(malformed_publish, after(30ms))
        .expect(disconnect)
            .complete_with(success, after(1ms))
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos0, after(60ms));

    run_test(std::move(broker_side));
}

BOOST_FIXTURE_TEST_CASE(receive_malformed_pubrel, shared_test_data) {
    // packets
    auto malformed_pubrel = std::string { 98, 6, 0, 1, 0, 2, 31, 1 };

    auto disconnect = encoders::encode_disconnect(
        reason_codes::malformed_packet.value(),
        test::dprops_with_reason_string("Malformed PUBREL received: cannot decode")
    );

    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos2, after(30ms))
        .expect(pubrec)
            .complete_with(success, after(1ms))
            .reply_with(malformed_pubrel, after(2ms))
        .expect(disconnect)
            .complete_with(success, after(1ms))
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(pubrel, after(60ms))
        .expect(pubcomp)
            .complete_with(success, after(1ms));

    run_test(std::move(broker_side));
}

BOOST_FIXTURE_TEST_CASE(receive_invalid_rc_pubrel, shared_test_data) {
    // packets
    auto malformed_pubrel = encoders::encode_pubrel(1, uint8_t(0x04), {});

    auto disconnect = encoders::encode_disconnect(
        reason_codes::malformed_packet.value(),
        test::dprops_with_reason_string("Malformed PUBREL received: invalid Reason Code")
    );

    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos2, after(30ms))
        .expect(pubrec)
            .complete_with(success, after(1ms))
            .reply_with(malformed_pubrel, after(2ms))
        .expect(disconnect)
            .complete_with(success, after(1ms))
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(pubrel, after(60ms))
        .expect(pubcomp)
            .complete_with(success, after(1ms));

    run_test(std::move(broker_side));
}

BOOST_FIXTURE_TEST_CASE(fail_to_send_puback, shared_test_data) {
    // packets
    auto publish_qos1_dup = encoders::encode_publish(
        1, topic, payload, qos_e::at_least_once, retain_e::no, dup_e::yes, {}
    );

    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos1, after(30ms))
        .expect(puback)
            .complete_with(fail, after(1ms))
        .expect(connect)
            .complete_with(success, after(1ms))
            .reply_with(connack, after(2ms))
        .send(publish_qos1_dup, after(60ms))
        .expect(puback)
            .complete_with(success, after(1ms));

    run_test(std::move(broker_side));
}

BOOST_FIXTURE_TEST_CASE(fail_to_send_pubrec, shared_test_data) {
    // packets
    auto publish_qos2_dup = encoders::encode_publish(
        1, topic, payload, qos_e::exactly_once, retain_e::no, dup_e::yes, {}
    );

    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos2, after(30ms))
        .expect(pubrec)
            .complete_with(fail, after(1ms))
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos2_dup, after(60ms))
        .expect(pubrec)
            .complete_with(success, after(1ms))
            .reply_with(pubrel, after(2ms))
        .expect(pubcomp)
            .complete_with(success, after(1ms));

    run_test(std::move(broker_side));
}

BOOST_FIXTURE_TEST_CASE(broker_fails_to_receive_pubrec, shared_test_data) {
    // packets
    auto publish_dup = encoders::encode_publish(
        1, topic, payload, qos_e::exactly_once, retain_e::no, dup_e::yes, {}
    );

    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos2, after(30ms))
        // write completed, but the broker did not actually
        // receive pubrec, it will resend publish again
        .expect(pubrec)
            .complete_with(success, after(1ms))
            .reply_with(fail, after(3ms))
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_dup, after(60ms))
        .expect(pubrec)
            .complete_with(success, after(1ms))
            .reply_with(pubrel, after(2ms))
        .expect(pubcomp)
            .complete_with(success, after(1ms));

    run_test(std::move(broker_side));
}

BOOST_FIXTURE_TEST_CASE(fail_to_send_pubcomp, shared_test_data) {
    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(publish_qos2, after(30ms))
        .expect(pubrec)
            .complete_with(success, after(1ms))
            .reply_with(pubrel, after(2ms))
        .expect(pubcomp)
            .complete_with(fail, after(1ms))
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms))
        .send(pubrel, after(60ms))
        .expect(pubcomp)
            .complete_with(success, after(1ms));

    run_test(std::move(broker_side));
}

BOOST_FIXTURE_TEST_CASE(receive_big_publish, shared_test_data) {
    // data
    connect_props cprops;
    cprops[prop::maximum_packet_size] = 10'000'000;

    publish_props big_props;
    for (int i = 0; i < 50; i++)
        big_props[prop::user_property].emplace_back(
            std::string(65534, 'u'), std::string(65534, 'v')
        );

    // packets
    auto connect_big_packets = encoders::encode_connect(
        "", std::nullopt, std::nullopt, 60, false, cprops, std::nullopt
    );
    auto big_publish = encoders::encode_publish(
        1, topic, payload,
        qos_e::at_most_once, retain_e::no, dup_e::no,
        std::move(big_props)
    );

    test::msg_exchange broker_side;
    broker_side
        .expect(connect_big_packets)
            .complete_with(success, after(1ms))
            .reply_with(connack, after(2ms))
        .send(big_publish, after(30ms));

    run_test(std::move(broker_side), cprops);
}

BOOST_FIXTURE_TEST_CASE(receive_buffer_overflow, shared_test_data) {
    constexpr int expected_handlers_called = 1;
    int handlers_called = 0;

    test::msg_exchange broker_side;
    broker_side
        .expect(connect)
            .complete_with(success, after(0ms))
            .reply_with(connack, after(0ms));

    std::vector<std::string> buffers;
    buffers.reserve(65536);

    for (int i = 0; i < 65536; ++i)
        buffers.push_back(
            encoders::encode_publish(
                0, "topic_" + std::to_string(i),
                "payload", qos_e::at_most_once,
                retain_e::no, dup_e::no, {}
            )
        );

    broker_side.send(boost::algorithm::join(buffers, ""), after(30ms));

    asio::io_context ioc;
    auto executor = ioc.get_executor();
    auto& broker = asio::make_service<test::test_broker>(
        ioc, executor, std::move(broker_side)
    );

    using client_type = mqtt_client<test::test_stream>;
    client_type c(executor);
    c.brokers("127.0.0.1")
        .async_run(asio::detached);

    test::test_timer timer(executor);
    timer.expires_after(10s);
    timer.async_wait(
        [&](error_code) {
            c.async_receive([&](
                    error_code ec, std::string rec_topic,
                    std::string rec_payload, publish_props
                ){
                    ++handlers_called;
                    BOOST_TEST(!ec);
                    BOOST_TEST("topic_1" == rec_topic);
                    BOOST_TEST(payload == rec_payload);
                    c.cancel();
                }
            );
        }
    );

    broker.run(ioc);
    BOOST_TEST(handlers_called == expected_handlers_called);
    BOOST_TEST(broker.received_all_expected());
}

BOOST_AUTO_TEST_SUITE_END();
