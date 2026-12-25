#pragma once
#include <algorithm>
#include <array>
#include <bit>
#include <bitset>
#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace pm {
constexpr int max_price = 10000;
constexpr int words = (max_price + 64) / 64;
enum class Side { bid, ask };
enum class Operation { set, add };
struct Level {
    Side side;
    int price;
    std::int64_t size;
    Operation operation = Operation::set;
};

class Occupied {
    std::array<std::uint64_t, words> bits_{};
    std::array<std::uint64_t, (words + 63) / 64> summary_{};
    std::size_t size_ = 0;
public:
    std::size_t size() const { return size_; }
    void set(int price, bool present) {
        auto word = price / 64;
        auto mask = std::uint64_t{1} << (price % 64);
        if (present == ((bits_[word] & mask) != 0)) return;
        if (present) {
            bits_[word] |= mask;
            ++size_;
        } else {
            bits_[word] &= ~mask;
            --size_;
        }
        auto summary_mask = std::uint64_t{1} << (word % 64);
        if (bits_[word]) summary_[word / 64] |= summary_mask;
        else summary_[word / 64] &= ~summary_mask;
    }
    void visit(bool highest, auto emit) const {
        auto first = [highest](std::uint64_t bits) {
            return highest ? 63 - std::countl_zero(bits) : std::countr_zero(bits);
        };
        for (int i = 0; i < static_cast<int>(summary_.size()); ++i) {
            int s = highest ? static_cast<int>(summary_.size()) - 1 - i : i;
            auto remaining = summary_[s];
            while (remaining) {
                int word = first(remaining);
                remaining &= ~(std::uint64_t{1} << word);
                int index = s * 64 + word;
                auto bits = bits_[index];
                while (bits) {
                    int bit = first(bits);
                    if (!emit(index * 64 + bit)) return;
                    bits &= ~(std::uint64_t{1} << bit);
                }
            }
        }
    }
    std::optional<int> best(bool highest) const {
        std::optional<int> result;
        visit(highest, [&](int price) {
            result = price;
            return false;
        });
        return result;
    }
};

class Book {
    std::array<std::int64_t, max_price + 1> bids_{};
    std::array<std::int64_t, max_price + 1> asks_{};
    Occupied bid_bits_, ask_bits_;

    std::int64_t assign(Side side, int price, std::int64_t size) {
        auto old = std::exchange((side == Side::bid ? bids_ : asks_)[price], size);
        (side == Side::bid ? bid_bits_ : ask_bits_).set(price, size != 0);
        return old;
    }
    static void validate(const Level& level, bool snapshot) {
        if (level.price < 0 || level.price > max_price) throw std::invalid_argument("price_out_of_range");
        if (level.side != Side::bid && level.side != Side::ask) throw std::invalid_argument("invalid_side");
        if (level.operation != Operation::set && level.operation != Operation::add)
            throw std::invalid_argument("invalid_operation");
        if ((snapshot || level.operation == Operation::set) && level.size < 0)
            throw std::invalid_argument("negative_size");
        if (snapshot && level.operation != Operation::set) throw std::invalid_argument("snapshot_requires_set");
    }
    static void validate_levels(const std::vector<Level>& levels, bool snapshot) {
        std::bitset<2 * (max_price + 1)> seen;
        int bid = -1, ask = max_price + 1;
        for (const auto& level : levels) {
            validate(level, snapshot);
            auto index = level.price + (level.side == Side::ask ? max_price + 1 : 0);
            if (seen[index]) throw std::invalid_argument("duplicate_level");
            seen[index] = true;
            if (snapshot && level.size) {
                if (level.side == Side::bid) bid = std::max(bid, level.price);
                else ask = std::min(ask, level.price);
            }
        }
        if (bid >= ask) throw std::invalid_argument("crossed_book");
    }
    std::int64_t resolve(const Level& level) const {
        if (level.operation == Operation::set) return level.size;
        auto old = (level.side == Side::bid ? bids_ : asks_)[level.price];
        if (level.size > std::numeric_limits<std::int64_t>::max() - old)
            throw std::overflow_error("size_overflow");
        if (level.size < -old) throw std::invalid_argument("negative_result");
        return old + level.size;
    }
    bool crossed() const {
        auto bid = best_bid(), ask = best_ask();
        return bid && ask && *bid >= *ask;
    }
public:
    std::optional<int> best_bid() const { return bid_bits_.best(true); }
    std::optional<int> best_ask() const { return ask_bits_.best(false); }
    std::int64_t quantity(Side side, int price) const {
        if (price < 0 || price > max_price) throw std::invalid_argument("price_out_of_range");
        if (side != Side::bid && side != Side::ask) throw std::invalid_argument("invalid_side");
        return (side == Side::bid ? bids_ : asks_)[price];
    }
    void snapshot(const std::vector<Level>& levels) {
        validate_levels(levels, true);
        bids_.fill(0);
        asks_.fill(0);
        bid_bits_ = {};
        ask_bits_ = {};
        for (const auto& level : levels) assign(level.side, level.price, level.size);
    }
    void update(const std::vector<Level>& levels) {
        if (levels.size() == 1) {
            const auto& level = levels.front();
            validate(level, false);
            auto old = assign(level.side, level.price, resolve(level));
            if (crossed()) {
                assign(level.side, level.price, old);
                throw std::invalid_argument("crossed_book");
            }
            return;
        }
        validate_levels(levels, false);
        std::vector<std::int64_t> sizes;
        sizes.reserve(levels.size());
        for (const auto& level : levels) sizes.push_back(resolve(level));

        // Once all sizes are valid, reuse their storage for rollback.
        for (std::size_t i = 0; i < levels.size(); ++i)
            sizes[i] = assign(levels[i].side, levels[i].price, sizes[i]);
        if (crossed()) {
            for (std::size_t i = 0; i < levels.size(); ++i)
                assign(levels[i].side, levels[i].price, sizes[i]);
            throw std::invalid_argument("crossed_book");
        }
    }
    std::vector<std::pair<int, std::int64_t>> depth(Side side, std::size_t count) const {
        if (side != Side::bid && side != Side::ask) throw std::invalid_argument("invalid_side");
        const auto& occupied = side == Side::bid ? bid_bits_ : ask_bits_;
        const auto& quantities = side == Side::bid ? bids_ : asks_;
        std::vector<std::pair<int, std::int64_t>> out;
        count = std::min(count, occupied.size());
        if (!count) return out;
        out.reserve(count);
        occupied.visit(side == Side::bid, [&](int price) {
            out.emplace_back(price, quantities[price]);
            return out.size() < count;
        });
        return out;
    }
};
}
