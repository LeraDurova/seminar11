// Задача 2: мультиплексирование двух TCP-источников (оператор ||)
#include <boost/asio.hpp>
#include <boost/asio/experimental/awaitable_operators.hpp>
#include <boost/system/system_error.hpp>
#include <iostream>
#include <string>
#include <exception>
#include <chrono>

namespace asio = boost::asio;
using asio::ip::tcp;
using asio::experimental::awaitable_operators::operator||;

struct ReadEvent {
    std::string source;
    std::string payload;
    bool closed = false;
};

asio::awaitable<ReadEvent> read_from(tcp::socket& sock, const char* name) {
    char buf[1024];
    auto [ec, n] = co_await sock.async_read_some(
        asio::buffer(buf),
        asio::as_tuple(asio::use_awaitable));

    if (ec == asio::error::eof) {
        co_return ReadEvent{name, {}, true};
    }
    if (ec) {
        throw boost::system::system_error(ec);
    }

    co_return ReadEvent{name, std::string(buf, n), false};
}

asio::awaitable<void> multiplexer(tcp::socket& sock1, tcp::socket& sock2) {
    bool sock1_open = true;
    bool sock2_open = true;

    while (sock1_open || sock2_open) {
        ReadEvent event;

        if (sock1_open && sock2_open) {
            auto result = co_await (
                read_from(sock1, "sock1") || read_from(sock2, "sock2"));

            event = std::visit(
                [](auto&& v) -> ReadEvent { return std::forward<decltype(v)>(v); },
                result);
        } else if (sock1_open) {
            event = co_await read_from(sock1, "sock1");
        } else {
            event = co_await read_from(sock2, "sock2");
        }

        if (event.closed) {
            std::cout << '[' << event.source << "] connection closed\n";
            if (event.source == "sock1") {
                sock1_open = false;
            } else {
                sock2_open = false;
            }
            continue;
        }

        std::cout << '[' << event.source << "] " << event.payload << '\n';
    }

    std::cout << "Both sockets closed, multiplexer finished.\n";
}

// Демо-серверы: по одному сообщению в каждый сокет за итерацию (честное чередование для ||)
asio::awaitable<void> paired_feed_servers(asio::io_context& io) {
    constexpr unsigned short port1 = 9101;
    constexpr unsigned short port2 = 9102;

    tcp::acceptor acceptor1(io, tcp::endpoint(tcp::v4(), port1));
    tcp::acceptor acceptor2(io, tcp::endpoint(tcp::v4(), port2));

    tcp::socket server1 = co_await acceptor1.async_accept(asio::use_awaitable);
    tcp::socket server2 = co_await acceptor2.async_accept(asio::use_awaitable);

    for (int i = 0; i < 5; ++i) {
        const std::string msg1 = "A message " + std::to_string(i) + "\n";
        const std::string msg2 = "B message " + std::to_string(i) + "\n";

        co_await asio::async_write(server1, asio::buffer(msg1), asio::use_awaitable);
        co_await asio::async_write(server2, asio::buffer(msg2), asio::use_awaitable);

        asio::steady_timer timer(co_await asio::this_coro::executor);
        timer.expires_after(std::chrono::milliseconds(50));
        co_await timer.async_wait(asio::use_awaitable);
    }

    server1.shutdown(tcp::socket::shutdown_send);
    server2.shutdown(tcp::socket::shutdown_send);
}

asio::awaitable<void> run_demo(asio::io_context& io) {
    constexpr unsigned short port1 = 9101;
    constexpr unsigned short port2 = 9102;

    asio::co_spawn(io, paired_feed_servers(io), asio::detached);

    auto ex = co_await asio::this_coro::executor;
    tcp::socket sock1(ex);
    tcp::socket sock2(ex);

    co_await sock1.async_connect(
        tcp::endpoint(asio::ip::make_address("127.0.0.1"), port1),
        asio::use_awaitable);
    co_await sock2.async_connect(
        tcp::endpoint(asio::ip::make_address("127.0.0.1"), port2),
        asio::use_awaitable);

    std::cout << "Connected to demo servers on " << port1 << " and " << port2 << '\n';
    co_await multiplexer(sock1, sock2);
}

int main(int argc, char* argv[]) {
    try {
        asio::io_context io;

        if (argc >= 3) {
            const unsigned short port1 = static_cast<unsigned short>(std::stoi(argv[1]));
            const unsigned short port2 = static_cast<unsigned short>(std::stoi(argv[2]));

            asio::co_spawn(
                io,
                [port1, port2]() -> asio::awaitable<void> {
                    auto ex = co_await asio::this_coro::executor;
                    tcp::socket sock1(ex);
                    tcp::socket sock2(ex);

                    co_await sock1.async_connect(
                        tcp::endpoint(asio::ip::make_address("127.0.0.1"), port1),
                        asio::use_awaitable);
                    co_await sock2.async_connect(
                        tcp::endpoint(asio::ip::make_address("127.0.0.1"), port2),
                        asio::use_awaitable);

                    co_await multiplexer(sock1, sock2);
                }(),
                asio::detached);
        } else {
            std::cout << "Demo mode: built-in test servers on 9101 and 9102\n";
            std::cout << "Usage: task2_mux <port1> <port2>  — connect to external servers\n";
            asio::co_spawn(
                io,
                [&io]() -> asio::awaitable<void> {
                    co_await run_demo(io);
                }(),
                asio::detached);
        }

        io.run();
    } catch (const std::exception& ex) {
        std::cerr << "Fatal: " << ex.what() << '\n';
        return 1;
    }
    return 0;
}
