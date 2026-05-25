// Задача 3: BankAccount с strand и конкурентными корутинами
#include <boost/asio.hpp>
#include <iostream>
#include <atomic>
#include <thread>
#include <vector>
#include <stdexcept>
#include <exception>

namespace asio = boost::asio;

class BankAccount {
public:
    explicit BankAccount(asio::any_io_executor ex)
        : strand_(asio::make_strand(std::move(ex))) {}

    asio::awaitable<void> async_deposit(std::int64_t amount) {
        co_await asio::post(strand_, asio::use_awaitable);
        balance_ += amount;
    }

    asio::awaitable<void> async_withdraw(std::int64_t amount) {
        co_await asio::post(strand_, asio::use_awaitable);
        if (amount > balance_) {
            throw std::invalid_argument("Insufficient funds");
        }
        balance_ -= amount;
    }

    asio::awaitable<std::int64_t> async_get_balance() {
        co_await asio::post(strand_, asio::use_awaitable);
        co_return balance_;
    }

private:
    asio::strand<asio::any_io_executor> strand_;
    std::int64_t balance_ = 0;
};

asio::awaitable<void> worker(
    int id,
    BankAccount& account,
    std::atomic<std::int64_t>& expected_balance,
    std::atomic<int>& pending) {
    std::int64_t local_delta = 0;

    try {
        for (int i = 0; i < 10; ++i) {
            const std::int64_t amount = (id * 31 + i * 7) % 100 + 1;
            co_await account.async_deposit(amount);
            local_delta += amount;
        }

        for (int i = 0; i < 10; ++i) {
            const std::int64_t amount = (id * 13 + i * 11) % 100 + 1;
            try {
                co_await account.async_withdraw(amount);
                local_delta -= amount;
            } catch (const std::invalid_argument&) {
                // недостаточно средств — ожидаемая ситуация
            }
        }
    } catch (...) {
        std::cerr << "worker " << id << ": unhandled error\n";
    }

    expected_balance.fetch_add(local_delta, std::memory_order_relaxed);

    if (pending.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        // последняя корутина завершилась
    }
}

asio::awaitable<void> run_bank_test(asio::io_context& io) {
    constexpr int kWorkers = 100;

    BankAccount account(io.get_executor());
    std::atomic<std::int64_t> expected_balance{0};
    std::atomic<int> pending{kWorkers};

    for (int i = 0; i < kWorkers; ++i) {
        asio::co_spawn(
            io,
            worker(i, account, expected_balance, pending),
            asio::detached);
    }

    while (pending.load(std::memory_order_acquire) != 0) {
        asio::steady_timer timer(co_await asio::this_coro::executor);
        timer.expires_after(std::chrono::milliseconds(10));
        co_await timer.async_wait(asio::use_awaitable);
    }

    const std::int64_t actual = co_await account.async_get_balance();
    const std::int64_t expected = expected_balance.load(std::memory_order_relaxed);

    std::cout << "Final balance:    " << actual << '\n';
    std::cout << "Expected balance: " << expected << '\n';

    if (actual == expected) {
        std::cout << "OK: balance matches expected value (no data races).\n";
    } else {
        std::cout << "MISMATCH: possible race or logic error!\n";
    }
}

int main() {
    try {
        constexpr int kThreads = 4;

        asio::io_context io;
        asio::co_spawn(io, run_bank_test(io), asio::detached);

        std::vector<std::thread> pool;
        pool.reserve(kThreads);
        for (int i = 0; i < kThreads; ++i) {
            pool.emplace_back([&io] { io.run(); });
        }
        for (auto& t : pool) {
            t.join();
        }
    } catch (const std::exception& ex) {
        std::cerr << "Fatal: " << ex.what() << '\n';
        return 1;
    }
    return 0;
}
