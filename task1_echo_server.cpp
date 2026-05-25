// Задача 1: TCP echo-сервер на корутинах Boost.Asio
#include <boost/asio.hpp>
#include <boost/system/system_error.hpp>
#include <iostream>
#include <exception>

namespace asio = boost::asio;
using asio::ip::tcp;

asio::awaitable<void> echo_session(tcp::socket sock) {
    char data[1024];
    try {
        for (;;) {
            auto [ec, n] = co_await sock.async_read_some(
                asio::buffer(data),
                asio::as_tuple(asio::use_awaitable));

            if (ec == asio::error::eof) {
                break;
            }
            if (ec) {
                throw boost::system::system_error(ec);
            }

            co_await asio::async_write(
                sock,
                asio::buffer(data, n),
                asio::use_awaitable);
        }
    } catch (const std::exception& ex) {
        std::cerr << "echo_session: " << ex.what() << '\n';
    } catch (...) {
        std::cerr << "echo_session: unknown error\n";
    }
}

asio::awaitable<void> accept_loop(tcp::acceptor acceptor) {
    auto ex = acceptor.get_executor();
    for (;;) {
        tcp::socket sock = co_await acceptor.async_accept(asio::use_awaitable);
        asio::co_spawn(
            ex,
            echo_session(std::move(sock)),
            asio::detached);
    }
}

int main() {
    try {
        constexpr unsigned short port = 9000;

        asio::io_context io;
        tcp::acceptor acceptor(io, tcp::endpoint(tcp::v4(), port));

        std::cout << "Echo server listening on port " << port << " (single-threaded io_context)\n";

        asio::co_spawn(io, accept_loop(std::move(acceptor)), asio::detached);
        io.run();
    } catch (const std::exception& ex) {
        std::cerr << "Fatal: " << ex.what() << '\n';
        return 1;
    }
    return 0;
}
