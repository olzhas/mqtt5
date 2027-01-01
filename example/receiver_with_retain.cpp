//
// Copyright (c) 2023-2026 Ivica Siladic, Bruno Iljazovic, Korina Simicevic
//
// Distributed under the Boost Software License, Version 1.0.
// (See accompanying file LICENSE or copy at http://www.boost.org/LICENSE_1_0.txt)
//

#include <boost/asio/use_awaitable.hpp>
#ifdef BOOST_ASIO_HAS_CO_AWAIT

//[receiver_with_retain
#include <boost/mqtt5/mqtt_client.hpp>
#include <boost/mqtt5/reason_codes.hpp>
#include <boost/mqtt5/types.hpp>

#include <boost/asio/as_tuple.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/deferred.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/signal_set.hpp>

#include <csignal>
#include <cstdint>
#include <exception>
#include <iostream>
#include <string>

struct config {
    std::string brokers = "broker.hivemq.com";
    std::uint16_t port = 1883;
    std::string client_id = "boost_mqtt5_retain";
};

constexpr auto use_nothrow_awaitable = boost::asio::as_tuple(boost::asio::deferred);
using client_type = boost::mqtt5::mqtt_client<boost::asio::ip::tcp::socket>;

boost::asio::awaitable<bool> subscribe(client_type& client) {
    boost::mqtt5::subscribe_topic sub_topic {
        "test",
        boost::mqtt5::subscribe_options {
            boost::mqtt5::qos_e::exactly_once,
            boost::mqtt5::no_local_e::no,
            boost::mqtt5::retain_as_published_e::retain, // Preserve RETAIN on live messages.
            boost::mqtt5::retain_handling_e::send // Send retained messages on subscription.
        }
    };

    auto&& [ec, sub_codes, sub_props] = co_await client.async_subscribe(
        sub_topic, boost::mqtt5::subscribe_props {}, use_nothrow_awaitable
    );
    if (ec || sub_codes[0]) {
        std::cerr << "Subscribe failed: " << (ec ? ec.message() : sub_codes[0].message()) << std::endl;
        co_return false;
    }
    co_return true;
}

boost::asio::awaitable<void> subscribe_and_receive(client_type& client) {
    while (co_await subscribe(client)) {
        for (;;) {
            auto&& [ec, topic, payload, publish_props, retain] =
                co_await client.async_receive_with_retain(use_nothrow_awaitable);

            if (ec == boost::mqtt5::client::error::session_expired)
                break; // Subscribe again after losing the previous session.
            if (ec)
                co_return;

            std::cout << "Received message from the Broker" << std::endl;
            std::cout << "\t topic: " << topic << std::endl;
            std::cout << "\t payload: " << payload << std::endl;
            std::cout << "\t RETAIN: " << (retain == boost::mqtt5::retain_e::yes) << std::endl;
        }
    }
}

int main(int argc, char** argv) {
    config cfg;
    if (argc == 4) {
        cfg.brokers = argv[1];
        cfg.port = std::uint16_t(std::stoi(argv[2]));
        cfg.client_id = argv[3];
    }

    boost::asio::io_context ioc;
    client_type client(ioc);
    client.brokers(cfg.brokers, cfg.port)
        .credentials(cfg.client_id)
        .async_run(boost::asio::detached);

    // Stop the Client on a signal or when the receiver cancels the wait.
    boost::asio::signal_set signals(ioc, SIGINT, SIGTERM);
    signals.async_wait([&client](boost::mqtt5::error_code, int) {
        client.cancel();
    });

    co_spawn(
        ioc,
        subscribe_and_receive(client),
        [&signals](std::exception_ptr e) {
            signals.cancel();
            if (e)
                std::rethrow_exception(e);
        }
    );

    ioc.run();
}

//]

#else

#include <iostream>

int main() {
    std::cout << "This example requires C++20 standard to compile and run" << std::endl;
}

#endif
