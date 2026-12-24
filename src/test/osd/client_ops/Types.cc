// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Types.h"

#include <algorithm>
#include <charconv>
#include <cstring>
#include <ranges>
#include <span>
#include <string>

#include <boost/endian/buffers.hpp>
#include <fmt/format.h>

namespace client_ops {

using std::string;
using std::vector;

namespace {

/// A part of a value that the model made up
struct Hole {
  enum Kind {
    time,               ///< utime_t or real_time: seconds and nanoseconds
    time_ns,            ///< in one number
    time_text,          ///< seconds.fraction
    time_ns_text,       ///< in one number, printed
    time_ns_down_text,  ///< the same, from the highest number down
    version,
    version_text,
    random_bytes,
    random_text,        ///< base64
    uuid,
    length,             ///< of something with a printed version in it
  } kind;
  size_t at, len;               ///< in the guess
  size_t other_at, other_len;

  bool is_random() const {
    return kind == random_bytes || kind == random_text || kind == uuid;
  }
};

bool is_digit(char c) { return c >= '0' && c <= '9'; }
bool is_hex(char c) { return is_digit(c) || (c >= 'a' && c <= 'f'); }

template <typename T>
std::optional<T> number_at(const string& s, size_t at)
{
  if (at + sizeof(T) > s.size()) {
    return std::nullopt;
  }
  boost::endian::little_uint64_buf_t le;
  memset(&le, 0, sizeof(le));
  memcpy(&le, s.data() + at, sizeof(T));
  return T(le.value());
}

template <typename T>
void put_number(string& s, size_t at, T v)
{
  const boost::endian::little_uint64_buf_t le(v);
  memcpy(s.data() + at, &le, sizeof(T));
}

size_t digits_from(const string& s, size_t at)
{
  size_t end = at;
  while (end < s.size() && is_digit(s[end])) {
    ++end;
  }
  return end;
}

std::optional<uint64_t> parse(const string& s, size_t at, size_t end)
{
  uint64_t v;
  auto [p, ec] = std::from_chars(s.data() + at, s.data() + end, v);
  return ec == std::errc() && p == s.data() + end && at < end ? std::optional(v) : std::nullopt;
}

/// Tells times from other numbers
bool may_be_time(uint64_t ns)
{
  static const uint64_t now = ceph::real_clock::now().time_since_epoch().count();
  constexpr uint64_t year = 365ull * 86400 * 1000000000;
  return ns > now - year && ns < now + 50 * year;
}

int base64_digit(char c)
{
  static const string digits =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  const auto p = digits.find(c);
  return p == string::npos ? -1 : p;
}

/// other has the random bits of guess the other way round
bool random_pair(Hole::Kind kind, char guess, char other)
{
  if (kind == Hole::random_bytes) {
    return (guess ^ other) == char(other_random);
  }
  const int a = base64_digit(guess), b = base64_digit(other);
  // 6 bits each, but the last one may have fewer
  return a >= 0 && b >= 0 && ((a ^ b) == 0x15 || (a ^ b) == 0x14 || (a ^ b) == 0x10);
}

bool uuid_at(const string& s, size_t at)
{
  if (at + 36 > s.size()) {
    return false;
  }
  for (size_t i = 0; i < 36; ++i) {
    const bool dash = i == 8 || i == 13 || i == 18 || i == 23;
    if (dash ? s[at + i] != '-' : !is_hex(s[at + i])) {
      return false;
    }
  }
  return true;
}

struct Number {
  Learned::Unit unit;
  uint64_t value;
  size_t len;
};

/// The number at an offset, if there is one of this kind
std::optional<Number> read_number(Hole::Kind kind, const string& s, size_t at)
{
  switch (kind) {
  case Hole::time:
    {
      auto sec = number_at<uint32_t>(s, at), nsec = number_at<uint32_t>(s, at + 4);
      if (sec && nsec && *nsec < 1000000000) {
        return Number{Learned::ns, *sec * 1000000000ull + *nsec, 8};
      }
    }
    break;
  case Hole::time_ns:
  case Hole::version:
    if (auto v = number_at<uint64_t>(s, at); v) {
      return Number{kind == Hole::version ? Learned::version : Learned::ns, *v, 8};
    }
    break;
  case Hole::time_text:
    {
      const size_t dot = digits_from(s, at);
      if (dot >= s.size() || s[dot] != '.') {
        break;
      }
      const size_t end = digits_from(s, dot + 1);
      const size_t precision = end - dot - 1;
      auto sec = parse(s, at, dot), fraction = parse(s, dot + 1, end);
      if (sec && fraction && *sec < UINT32_MAX && (precision == 6 || precision == 9)) {
        return precision == 9 ?
          Number{Learned::ns, *sec * 1000000000 + *fraction, end - at} :
          Number{Learned::us, *sec * 1000000 + *fraction, end - at};
      }
    }
    break;
  case Hole::time_ns_text:
  case Hole::time_ns_down_text:
  case Hole::version_text:
    if (auto v = parse(s, at, digits_from(s, at)); v) {
      return Number{kind == Hole::version_text ? Learned::version : Learned::ns,
                    kind == Hole::time_ns_down_text ? UINT64_MAX - *v : *v,
                    digits_from(s, at) - at};
    }
    break;
  default:
    break;
  }
  return std::nullopt;
}

/// Write a number like the one that is there; false if it has another length
bool write_number(Hole::Kind kind, string& s, size_t at, size_t len, uint64_t v)
{
  string text;
  switch (kind) {
  case Hole::time:
    put_number<uint32_t>(s, at, v / 1000000000);
    put_number<uint32_t>(s, at + 4, v % 1000000000);
    return true;
  case Hole::time_ns:
  case Hole::version:
    put_number<uint64_t>(s, at, v);
    return true;
  case Hole::time_text:
    {
      const size_t dot = digits_from(s, at) - at;
      const uint64_t second = len - dot - 1 == 9 ? 1000000000 : 1000000;
      text = fmt::format("{:0{}}.{:0{}}", v / second, dot, v % second, len - dot - 1);
    }
    break;
  case Hole::time_ns_down_text:
    v = UINT64_MAX - v;
    [[fallthrough]];
  case Hole::time_ns_text:
    text = fmt::format("{:0{}}", v, len);
    break;
  case Hole::version_text:
    text = std::to_string(v);
    break;
  default:
    return false;
  }
  if (text.size() != len) {
    return false;
  }
  s.replace(at, len, text);
  return true;
}

/// What the difference between a and b at these offsets is; nothing before
/// a_from and b_from belongs to it
std::optional<Hole> explain(const string& a, size_t i, size_t a_from,
                            const string& b, size_t j, size_t b_from)
{
  auto later = [] (std::optional<Number> x, std::optional<Number> y) {
    const uint64_t step = other_clock.count();
    return x && y && may_be_time(x->value) &&
      (y->value - x->value == step || x->value - y->value == step);
  };
  auto hole = [&] (Hole::Kind kind, size_t back, size_t len, size_t other_len) {
    return Hole{kind, i - back, len, j - back, other_len};
  };
  // when only the nanoseconds differ, it begins with the seconds
  for (size_t back : {4, 0}) {
    if (i >= a_from + back && j >= b_from + back &&
        later(read_number(Hole::time, a, i - back), read_number(Hole::time, b, j - back))) {
      return hole(Hole::time, back, 8, 8);
    }
  }
  if (later(read_number(Hole::time_ns, a, i), read_number(Hole::time_ns, b, j))) {
    return hole(Hole::time_ns, 0, 8, 8);
  }
  // Printed by other_version_text(): "12.3" and "12/.3"
  if (a.compare(i, 1, ".") == 0 && b.compare(j, 2, "/.") == 0) {
    size_t back = 0;
    while (i > a_from + back && j > b_from + back && is_digit(a[i - back - 1])) {
      ++back;
    }
    auto x = read_number(Hole::version_text, a, i - back);
    if (x && b.compare(j - back, back + 1, other_version_text(x->value)) == 0) {
      return hole(Hole::version_text, back, back, back + 1);
    }
  }
  if (a.size() != b.size()) {
    auto x = number_at<uint32_t>(a, i), y = number_at<uint32_t>(b, j);
    const int64_t longer = int64_t(b.size()) - int64_t(a.size());
    const int64_t d = x && y ? int64_t(*y) - int64_t(*x) : 0;
    if (d && (d < 0) == (longer < 0) && std::abs(d) <= std::abs(longer)) {
      return hole(Hole::length, 0, 4, 4);
    }
  }
  for (size_t back = 0; back < 36 && back <= i - a_from && back <= j - b_from; ++back) {
    if (uuid_at(a, i - back) && uuid_at(b, j - back)) {
      return hole(Hole::uuid, back, 36, 36);
    }
  }

  // "99" and "9900" differ after the end of the first
  const auto a_end = digits_from(a, i), b_end = digits_from(b, j);
  size_t back = 0;
  while (i > a_from + back && j > b_from + back && is_digit(a[i - back - 1])) {
    ++back;
  }
  if (a_end + back > i && b_end > j) {
    // seconds.fraction, seen from either side of the dot
    for (size_t start : {i - back, i - std::min(i, back + 1 + 10),
                         i - std::min(i, back + 1 + 11)}) {
      const size_t to_start = i - start;
      if (start < a_from || to_start > j || (start && is_digit(a[start - 1]))) {
        continue;
      }
      auto x = read_number(Hole::time_text, a, start);
      auto y = read_number(Hole::time_text, b, j - to_start);
      if (!x || !y || start + x->len <= i) {
        continue;
      }
      const uint64_t step = x->unit == Learned::ns ? other_clock.count() : 1;
      const uint64_t d = y->value > x->value ? y->value - x->value : x->value - y->value;
      if ((x->unit == Learned::ns ? d == step : d <= step + 1) &&
          may_be_time(x->unit == Learned::ns ? x->value : x->value * 1000)) {
        return hole(Hole::time_text, to_start, x->len, y->len);
      }
    }
    for (auto kind : {Hole::time_ns_text, Hole::time_ns_down_text}) {
      // cls_rgw has one more digit before it, for how long the number is
      for (size_t skip = 0; skip <= std::min<size_t>(back, 1); ++skip) {
        const size_t from = back - skip;
        if (later(read_number(kind, a, i - from), read_number(kind, b, j - from))) {
          return hole(kind, from, a_end - i + from, b_end - j + from);
        }
      }
    }
    auto x = read_number(Hole::version_text, a, i - back);
    auto y = read_number(Hole::version_text, b, j - back);
    // One with more digits makes b longer. If it is not, these are random bytes.
    auto printed = [] (const Number& n) { return std::to_string(n.value).size() == n.len; };
    if (x && y && y->value == other_version(x->value) && printed(*x) && printed(*y) &&
        b.size() - j + x->len >= a.size() - i + y->len) {
      return hole(Hole::version_text, back, a_end - i + back, b_end - j + back);
    }
  }
  // The low bytes of the two can be the same
  for (size_t back = 0; back < 8 && back <= i - a_from && back <= j - b_from; ++back) {
    if (auto x = read_number(Hole::version, a, i - back),
             y = read_number(Hole::version, b, j - back);
        x && y && x->value < 1ull << 48 && y->value == other_version(x->value)) {
      return hole(Hole::version, back, 8, 8);
    }
  }
  auto random = [&] (Hole::Kind kind) {
    size_t n = 0;
    while (i + n < a.size() && j + n < b.size() && random_pair(kind, a[i + n], b[j + n])) {
      ++n;
    }
    return hole(kind, 0, n, n);
  };
  const Hole bytes = random(Hole::random_bytes), text = random(Hole::random_text);
  const Hole& longest = bytes.len >= text.len ? bytes : text;
  return longest.len ? std::optional(longest) : std::nullopt;
}

/// Where a and b differ. If a difference is of no known kind, it is an error to
/// have it in anything that is stored or returned, and *unknown is its offset.
vector<Hole> find_holes(const string& a, const string& b, size_t *unknown)
{
  vector<Hole> holes;
  size_t i = 0, j = 0, a_from = 0, b_from = 0;
  *unknown = string::npos;
  while (i < a.size() || j < b.size()) {
    if (i < a.size() && j < b.size() && a[i] == b[j]) {
      ++i;
      ++j;
      continue;
    }
    auto h = explain(a, i, a_from, b, j, b_from);
    if (!h) {
      *unknown = i;
      break;
    }
    a_from = i = h->at + h->len;
    b_from = j = h->other_at + h->other_len;
    holes.push_back(*h);
  }
  return holes;
}

bool in_range(const Number& guess, const Number& real, const Slack& slack)
{
  const bool less = real.value < guess.value;
  const uint64_t d = less ? guess.value - real.value : real.value - guess.value;
  switch (guess.unit) {
  case Learned::version:
    return d <= (less ? slack.below : slack.above);
  case Learned::ns:
    return d <= uint64_t((less ? slack.earlier : slack.later).count());
  case Learned::us:
    return d <= uint64_t((less ? slack.earlier : slack.later).count()) / 1000 + 1;
  }
  return false;
}

} // anonymous namespace

bool same(const string& guess, const string *other, const string& real,
          const Slack& slack, Learned& learned, size_t *where)
{
  Learned added;
  size_t i = 0, k = 0;
  const int64_t longer = int64_t(real.size()) - int64_t(guess.size());
  auto wrong = [&] {
    if (where) {
      // this piece may begin as it should
      while (i < guess.size() && k < real.size() && guess[i] == real[k]) {
        ++i;
        ++k;
      }
      *where = k;
    }
    return false;
  };
  // up to an offset in the guess, all must be the same, except for the lengths
  // of what has a version of another length in it
  auto fixed = [&] (size_t end) {
    while (i < end) {
      if (k < real.size() && guess[i] == real[k]) {
        ++i;
        ++k;
        continue;
      }
      auto x = number_at<uint32_t>(guess, i), y = number_at<uint32_t>(real, k);
      const int64_t d = x && y ? int64_t(*y) - int64_t(*x) : 0;
      if (!other || !d || (d < 0) != (longer < 0) || std::abs(d) > std::abs(longer) ||
          i + 4 > end) {
        return false;
      }
      i += 4;
      k += 4;
    }
    return true;
  };

  vector<Hole> holes;
  size_t unknown = string::npos;
  if (other) {
    holes = find_holes(guess, *other, &unknown);
  }
  for (auto& h : holes) {
    if (!fixed(h.at)) {
      return wrong();
    }
    if (h.is_random()) {
      if (k + h.len > real.size()) {
        return wrong();
      }
      const string made_up = guess.substr(i, h.len), is = real.substr(k, h.len);
      if ((h.kind == Hole::uuid && !uuid_at(is, 0)) ||
          (h.kind == Hole::random_text &&
           !std::ranges::all_of(is, [] (char c) { return base64_digit(c) >= 0; }))) {
        return wrong();
      }
      auto known = learned.strings.find(made_up);
      if (known != learned.strings.end() ? known->second != is
          : added.strings.emplace(made_up, is).first->second != is) {
        return wrong();
      }
      i += h.len;
      k += h.len;
      continue;
    }
    if (h.kind == Hole::length) {
      auto x = number_at<uint32_t>(guess, i), y = number_at<uint32_t>(real, k);
      const int64_t d = x && y ? int64_t(*y) - int64_t(*x) : INT64_MAX;
      if (d < std::min<int64_t>(longer, 0) || d > std::max<int64_t>(longer, 0)) {
        return wrong();
      }
      i += 4;
      k += 4;
      continue;
    }
    auto x = read_number(h.kind, guess, i), y = read_number(h.kind, real, k);
    if (!x || !y || x->unit != y->unit || !in_range(*x, *y, slack) ||
        (h.kind != Hole::version_text ? x->len != y->len :
         std::to_string(y->value).size() != y->len)) {  // it has no zeros in front
      return wrong();
    }
    const auto known = learned.find(x->unit, x->value);
    if (known ? *known != y->value
        : added.numbers.emplace(std::pair(x->unit, x->value), y->value).first->second != y->value) {
      return wrong();
    }
    i += x->len;
    k += y->len;
  }
  if (!fixed(unknown == string::npos ? guess.size() : unknown) || i < guess.size() ||
      k < real.size()) {
    return wrong();
  }
  learned.merge(added);
  return true;
}

bool same(const bufferlist& guess, const std::optional<bufferlist>& other,
          const bufferlist& real, const Slack& slack, Learned& learned,
          size_t *where, const vector<JoinedTime>& joined)
{
  if (!other && guess.contents_equal(real)) {
    return true;
  }
  if (!other && !where) {
    return false;
  }
  string a = guess.to_str(), b = other ? other->to_str() : string();
  const string is = real.to_str();
  if (joined.empty() || a.size() != is.size() || b.size() != is.size()) {
    return same(a, other ? &b : nullptr, is, slack, learned, where);
  }
  Learned all = learned;
  for (auto& time : joined) {
    string bytes;
    for (auto at : time.at) {
      bytes += is[at];
    }
    const Number guessed{Learned::ns, time.guess, bytes.size()};
    const auto told = read_number(time.seconds ? Hole::time : Hole::time_ns, bytes, 0);
    if (!told || !in_range(guessed, *told, slack) ||
        all.numbers.emplace(std::pair(told->unit, time.guess), told->value).first->second !=
        told->value) {
      if (where) {
        *where = time.at[0];
      }
      return false;
    }
    for (auto at : time.at) {
      a[at] = b[at] = is[at];
    }
  }
  if (!same(a, &b, is, slack, all, where)) {
    return false;
  }
  learned = std::move(all);
  return true;
}

void mark_cut_time(Value& first, Value& second)
{
  if (!first.soft() && !second.soft()) {
    return;
  }
  const size_t cut = first.bl.length();
  const string all = first.bl.to_str() + second.bl.to_str();
  string other = first.other.value_or(first.bl).to_str();
  if (other.size() != cut) {
    return;
  }
  other += second.other.value_or(second.bl).to_str();
  size_t unknown;
  for (auto& h : find_holes(all, other, &unknown)) {
    if ((h.kind == Hole::time || h.kind == Hole::time_ns) && h.at < cut && h.at + h.len > cut) {
      const uint64_t time = read_number(h.kind, all, h.at)->value;
      const bool seconds = h.kind == Hole::time;
      first.cut_time = CutTime{int64_t(h.at), seconds, time};
      second.cut_time = CutTime{int64_t(h.at) - int64_t(cut), seconds, time};
      for (auto v : {&first, &second}) {
        if (!v->other) {
          v->other = v->bl;     // the other run differs in the other piece only
        }
      }
    }
  }
}

/// Put bytes of a time where it is in one of the pieces: those from a number on
static void put_cut_time(string& piece, const CutTime& cut, const string& bytes, size_t from)
{
  for (size_t i = from; i < bytes.size(); ++i) {
    if (const int64_t at = cut.at + int64_t(i); at >= 0 && at < int64_t(piece.size())) {
      piece[at] = bytes[i];
    }
  }
}

static string encode_cut_time(const CutTime& cut, uint64_t time)
{
  string bytes(8, 0);
  write_number(cut.seconds ? Hole::time : Hole::time_ns, bytes, 0, bytes.size(), time);
  return bytes;
}

bufferlist Value::with_half_a_time() const
{
  // The seconds most likely are what the model has
  string bytes = encode_cut_time(*cut_time, cut_time->guess);
  const size_t from = cut_time->seconds ? 4 : 0;
  for (size_t i = from; i < from + 4; ++i) {
    bytes[i] ^= other_random;
  }
  string piece = bl.to_str();
  put_cut_time(piece, *cut_time, bytes.substr(0, from + 4), from);
  bufferlist out;
  out.append(piece);
  return out;
}

bool learn(string& guess, string& other, const Learned& learned)
{
  size_t unknown;
  auto holes = find_holes(guess, other, &unknown);
  auto known = [&] (const Hole& h) -> std::optional<string> {
    if (h.is_random()) {
      auto p = learned.strings.find(guess.substr(h.at, h.len));
      return p == learned.strings.end() ? std::nullopt : std::optional(p->second);
    }
    auto x = read_number(h.kind, guess, h.at);
    auto v = x ? learned.find(x->unit, x->value) : std::nullopt;
    string real = guess.substr(h.at, h.len);
    return v && write_number(h.kind, real, 0, h.len, *v) ? std::optional(real) : std::nullopt;
  };
  // Lengths are right when all the versions in it are
  const bool versions = std::ranges::all_of(holes, [&] (const Hole& h) {
    return h.kind != Hole::version_text || known(h);
  });
  // from the end: the offsets before it stay
  for (auto& h : std::views::reverse(holes)) {
    std::optional<string> real;
    if (h.kind == Hole::length) {
      real = versions ? std::optional(guess.substr(h.at, h.len)) : std::nullopt;
    } else if (h.kind != Hole::version_text || versions) {
      real = known(h);
    }
    if (real) {
      guess.replace(h.at, h.len, *real);
      other.replace(h.other_at, h.other_len, *real);
    }
  }
  return guess == other;
}

ValueRef learn(const ValueRef& value, const Learned& learned)
{
  if (!value->soft()) {
    return value;
  }
  string guess = value->bl.to_str(), other = value->other->to_str();
  if (auto& cut = value->cut_time; cut) {
    const auto real = learned.find(Learned::ns, cut->guess);
    if (!real) {
      return value;
    }
    for (auto piece : {&guess, &other}) {
      put_cut_time(*piece, *cut, encode_cut_time(*cut, *real), 0);
    }
  }
  const bool all = learn(guess, other, learned);
  bufferlist bl, other_bl;
  bl.append(guess);
  other_bl.append(other);
  return all ? make_value(std::move(bl)) : make_value(std::move(bl), std::move(other_bl));
}

size_t difference(const string& a, const string& b)
{
  const size_t shorter = std::min(a.size(), b.size());
  const size_t head = std::mismatch(a.begin(), a.begin() + shorter, b.begin()).first - a.begin();
  size_t tail = 0;
  while (tail < shorter - head && a[a.size() - 1 - tail] == b[b.size() - 1 - tail]) {
    ++tail;
  }
  return std::max(a.size(), b.size()) - head - tail;
}

void Data::punch(uint64_t off, uint64_t len)
{
  const uint64_t end = off + len;
  auto p = extents->lower_bound(off);
  if (p != extents->begin()) {
    --p;
  }
  if (p == extents->end() || p->first >= end) {
    return;
  }
  auto& m = extents.write();
  auto i = m.lower_bound(off);
  if (i != m.begin()) {
    auto prev = std::prev(i);
    Extent& e = prev->second;
    const uint64_t e_end = prev->first + e.len;
    if (e_end > off) {
      if (e_end > end) {
        m[end] = Extent{e.value, e.off + (end - prev->first), e_end - end};
      }
      e.len = off - prev->first;
    }
  }
  i = m.lower_bound(off);
  while (i != m.end() && i->first < end) {
    const uint64_t e_end = i->first + i->second.len;
    if (e_end > end) {
      Extent tail{i->second.value, i->second.off + (end - i->first), e_end - end};
      m.erase(i);
      m[end] = tail;
      break;
    }
    i = m.erase(i);
  }
}

void Data::write(uint64_t off, ValueRef value)
{
  const uint64_t len = value->bl.length();
  if (!len) {
    return;
  }
  punch(off, len);
  extents.write()[off] = Extent{std::move(value), 0, len};
}

bufferlist Data::read(uint64_t off, uint64_t len, bool other_run) const
{
  bufferlist out;
  const uint64_t end = off + len;
  uint64_t pos = off;
  auto p = extents->upper_bound(off);
  if (p != extents->begin()) {
    --p;
  }
  for (; p != extents->end() && p->first < end; ++p) {
    const auto& [start, e] = *p;
    const uint64_t from = std::max(start, off);
    const uint64_t to = std::min(start + e.len, end);
    if (from >= to) {
      continue;
    }
    if (from > pos) {
      out.append_zero(from - pos);
    }
    bufferlist part;
    part.substr_of(other_run && e.value->cut_time ? e.value->with_half_a_time() : e.value->bl,
                   e.off + (from - start), to - from);
    out.claim_append(part);
    pos = to;
  }
  if (pos < end) {
    out.append_zero(end - pos);
  }
  return out;
}

vector<JoinedTime> Data::joined_times(uint64_t off, uint64_t len) const
{
  std::map<std::pair<uint64_t, bool>, std::pair<JoinedTime, size_t>> found;
  for (auto& [start, e] : *extents) {
    auto& cut = e.value->cut_time;
    if (!cut) {
      continue;
    }
    auto& [time, bytes] = found[{cut->guess, cut->seconds}];
    time.guess = cut->guess;
    time.seconds = cut->seconds;
    for (size_t i = 0; i < time.at.size(); ++i) {
      const int64_t in_extent = cut->at + int64_t(i) - int64_t(e.off);
      const int64_t in_read = int64_t(start) + in_extent - int64_t(off);
      if (in_extent >= 0 && in_extent < int64_t(e.len) && in_read >= 0 && in_read < int64_t(len)) {
        time.at[i] = in_read;
        ++bytes;
      }
    }
  }
  vector<JoinedTime> all;
  for (auto& [key, f] : found) {
    if (f.second == f.first.at.size()) {
      all.push_back(f.first);
    }
  }
  return all;
}

bool Data::any_soft() const
{
  return std::any_of(extents->begin(), extents->end(),
                     [] (auto& e) { return e.second.value->soft(); });
}

void Data::replace_soft(const std::function<ValueRef(const ValueRef&)>& f)
{
  if (!any_soft()) {
    return;
  }
  std::map<ValueRef, ValueRef> done;            // one can have several extents
  for (auto& [off, e] : extents.write()) {
    if (e.value->soft()) {
      auto& to = done[e.value];
      if (!to) {
        to = f(e.value);
        if (to->bl.length() != e.value->bl.length()) {
          to = e.value;         // no class prints a version into the data
        }
      }
      e.value = to;
    }
  }
}

void Data::adopt(const bufferlist& real)
{
  if (!any_soft()) {
    return;
  }
  for (auto& [off, e] : extents.write()) {
    if (e.value->soft()) {
      bufferlist part;
      part.substr_of(real, off, e.len);
      e = Extent{make_value(std::move(part)), 0, e.len};
    }
  }
}

bool Obj::any_soft() const
{
  auto soft = [] (auto& kv) { return kv.second->soft(); };
  return !soft_keys.empty() ||
    (omap_header && omap_header->soft()) ||
    data.any_soft() ||
    std::any_of(xattrs->begin(), xattrs->end(), soft) ||
    std::any_of(omap->begin(), omap->end(), soft);
}

void Obj::replace_soft(const std::function<ValueRef(const ValueRef&)>& value,
                       const std::function<bool(string&, string&)>& key)
{
  auto soft = [] (auto& kv) { return kv.second->soft(); };
  data.replace_soft(value);
  if (omap_header && omap_header->soft()) {
    omap_header = value(omap_header);
  }
  for (auto *values : {&xattrs, &omap}) {
    if (std::any_of((*values)->begin(), (*values)->end(), soft)) {
      for (auto& [k, v] : values->write()) {
        if (v->soft()) {
          v = value(v);
        }
      }
    }
  }
  decltype(soft_keys) left;
  vector<std::pair<string, ValueRef>> renamed;
  for (auto& [guess, other] : soft_keys) {
    auto name = std::pair(guess, other);
    const bool all = key(name.first, name.second);
    if (name.first != guess) {
      renamed.emplace_back(name.first, omap->find(guess)->second);
      omap.write().erase(guess);
    }
    if (!all) {
      left.insert(std::move(name));
    }
  }
  for (auto& [k, v] : renamed) {
    omap.write()[k] = v;
  }
  soft_keys = std::move(left);
}

bool World::any_soft() const
{
  return head.any_soft() ||
    std::any_of(clones.begin(), clones.end(),
                [] (auto& c) { return c.second->any_soft(); });
}

const World& World::other() const
{
  if (!soft) {
    return *this;
  }
  if (!other_world) {
    auto w = std::make_shared<World>(*this);
    w->soft = false;
    auto change = [] (Obj& o) {
      o.replace_soft([] (const ValueRef& v) { return of_other_run(*v); },
                     [] (string& guess, string& other) {
                       guess = other;
                       return true;
                     });
    };
    change(w->head);
    for (auto& [snap, clone] : w->clones) {
      if (clone->any_soft()) {
        clone = std::make_shared<Obj>(*clone);
        change(*clone);
      }
    }
    other_world = std::move(w);
  }
  return *other_world;
}

void World::learn_clock(const Learned& learned)
{
  if (asked.empty()) {
    return;
  }
  for (auto& [guess, real] : learned.numbers) {
    if (guess.first == Learned::version) {
      continue;
    }
    using ns = std::chrono::nanoseconds;
    const ns unit{guess.first == Learned::us ? 1000 : 1};
    const ceph::real_time then{unit * guess.second};
    const ns later = unit * int64_t(real - guess.second);
    // Each has asked a few times. When a lock expires is far from all of them.
    auto last = std::ranges::find_if(asked.rbegin(), asked.rend(), [&] (const Asked& a) {
      return then + unit > a.now && then - a.now < std::chrono::microseconds(100);
    });
    ClockOffset told{.known = true, .least = ns::max(), .most = ns::min()};
    for (auto& a : last == asked.rend() ? std::span(asked) : std::span(&*last, 1)) {
      told.least = std::min(told.least, a.now - a.to + later);
      told.most = std::max(told.most, a.now - a.from + later);
    }
    ahead.learn(told);
  }
}

void World::learn(const Learned& learned)
{
  learn_clock(learned);
  if (!soft || learned.empty()) {
    return;
  }
  auto change = [&] (Obj& o) {
    o.replace_soft([&] (const ValueRef& v) { return client_ops::learn(v, learned); },
                   [&] (string& guess, string& other) {
                     return client_ops::learn(guess, other, learned);
                   });
  };
  change(head);
  for (auto& [snap, clone] : clones) {
    if (clone->any_soft()) {
      clone = std::make_shared<Obj>(*clone);
      change(*clone);
    }
  }
  other_world.reset();
  soft = any_soft();
}

// find_object_context() for a snapshot
const Obj *World::at_snap(snapid_t snap, bool *is_head) const
{
  if (is_head) {
    *is_head = false;
  }
  if (!head.exists) {
    return nullptr;
  }
  if (snap > ss.seq) {
    if (is_head) {
      *is_head = true;
    }
    return &head;
  }
  auto c = std::lower_bound(ss.clones.begin(), ss.clones.end(), snap);
  if (c == ss.clones.end()) {
    return nullptr;
  }
  auto s = ss.clone_snaps.find(*c);
  if (s == ss.clone_snaps.end() ||
      std::find(s->second.begin(), s->second.end(), snap) == s->second.end()) {
    return nullptr;
  }
  auto o = clones.find(*c);
  return o == clones.end() ? nullptr : o->second.get();
}

// PrimaryLogPG::trim_object()
void World::remove_snap(snapid_t snap)
{
  removed_snaps.insert(snap);
  other_world.reset();
  for (auto c = ss.clone_snaps.begin(); c != ss.clone_snaps.end(); ++c) {
    auto& snaps = c->second;
    auto s = std::find(snaps.begin(), snaps.end(), snap);
    if (s == snaps.end()) {
      continue;
    }
    snaps.erase(s);
    if (snaps.empty()) {
      const snapid_t clone = c->first;
      auto p = std::find(ss.clones.begin(), ss.clones.end(), clone);
      if (p != ss.clones.begin()) {
        // what the older clone shares with the next one that is left
        auto& overlap = ss.clone_overlap[*std::prev(p)];
        interval_set<uint64_t> both;
        both.intersection_of(overlap, ss.clone_overlap[clone]);
        overlap.swap(both);
      }
      ss.clones.erase(p);
      ss.clone_overlap.erase(clone);
      ss.clone_size.erase(clone);
      ss.clone_snaps.erase(clone);
      clones.erase(clone);
      trimming.insert(clone);
    }
    return;
  }
}

void World::finish_trim(int steps)
{
  if (trim_steps() == 2 && steps) {
    reset_object();
    --steps;
  }
  if (trim_steps() == 1 && steps) {
    ss.seq = 0;
  }
  trimming.clear();
}

void World::reset_object()
{
  const snapid_t seq = ss.seq;
  head = Obj();
  ss = SnapSet();
  ss.seq = seq;
  clones.clear();
  trimming.clear();
  soft = false;
  other_world.reset();
}

} // namespace client_ops
