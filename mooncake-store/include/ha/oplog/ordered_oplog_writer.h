#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <vector>

#include <async_simple/Future.h>
#include <async_simple/Promise.h>
#include <ylt/util/tl/expected.hpp>

#include "ha/oplog/oplog_batch_types.h"
#include "types.h"

namespace mooncake {

struct OrderedOpLogWriterConfig {
    size_t max_entries_per_batch{1024};
    DurablePrefix initial_durable_prefix{};
    std::chrono::milliseconds retry_timeout{0};
};

enum class OrderedOpLogWriterTerminalReason {
    kRetryTimeout,
    kFenced,
    kNonRetryableWriteError,
};

struct OrderedOpLogWriterTerminalState {
    ErrorCode error;
    OrderedOpLogWriterTerminalReason reason;
    DurablePrefix durable_prefix;
    uint64_t occurred_at_ms;
};

class OrderedOpLogWriter {
   public:
    using DurableCallback = std::function<void(const OpLogEntry&)>;
    using TerminalCallback =
        std::function<void(const OrderedOpLogWriterTerminalState&)>;
    using WriteBatchFn =
        std::function<ErrorCode(const OpLogBatchRecord&, const DurablePrefix&)>;

    class Reservation {
       public:
        Reservation();
        Reservation(Reservation&& other) noexcept;
        Reservation& operator=(Reservation&& other) noexcept;
        Reservation(const Reservation&) = delete;
        Reservation& operator=(const Reservation&) = delete;
        ~Reservation();

       private:
        friend class OrderedOpLogWriter;
        Reservation(OrderedOpLogWriter* writer, uint64_t id, uint64_t slots);

        OrderedOpLogWriter* writer_{nullptr};
        uint64_t id_{0};
        uint64_t slots_{0};
    };

    class PendingHandle {
       public:
        PendingHandle();
        uint64_t sequence_id() const;

       private:
        friend class OrderedOpLogWriter;
        explicit PendingHandle(uint64_t sequence_id);

        uint64_t sequence_id_{0};
    };

    OrderedOpLogWriter(OrderedOpLogWriterConfig config,
                       WriteBatchFn write_batch,
                       TerminalCallback terminal_callback = {});
    virtual ~OrderedOpLogWriter();

    tl::expected<Reservation, ErrorCode> Reserve();
    // Reserve slots for one indivisible group of entries, to be committed
    // together via CommitBatch. The same admission cap applies, so a group
    // larger than max_entries_per_batch is rejected up front instead of
    // producing an oversized record the backend might refuse.
    tl::expected<Reservation, ErrorCode> ReserveBatch(size_t entry_count);
    virtual tl::expected<PendingHandle, ErrorCode> Commit(
        Reservation&& reservation, OpLogEntry entry, DurableCallback callback);
    // Commit all entries as one indivisible group: they are sealed into a
    // single batch record, so the durable prefix either covers every entry
    // or none of them. Splitting a repair-like set across records would let
    // a durable prefix capture a proper subset. The callback fires once per
    // entry, same as committing each entry on its own. The reservation must
    // come from ReserveBatch with a matching entry_count.
    virtual tl::expected<std::vector<PendingHandle>, ErrorCode> CommitBatch(
        Reservation&& reservation, std::vector<OpLogEntry> entries,
        DurableCallback callback);
    void Abort(Reservation&& reservation);

    // 返回只等待日志持久化的 future，与本地回调何时完成无关。
    // 这不会阻塞调用线程；若序号已经覆盖，
    // 即使发生终止错误或 Stop() 后也会立即返回 OK。
    // 仍未覆盖的序号若遇到终止错误，会收到该错误。
    // Stop() 或取消等待会返回 UNAVAILABLE_IN_CURRENT_STATUS。
    // 在写入器的互斥锁外兑现承诺，调用方可通过 co_await 等待，
    // 并用 via(executor) 选择后续代码的执行上下文。
    // 序号已经持久化时立即成功。否则在后台写入确认或释放等待者时完成，
    // 调用者可在这里等待，而无需持有业务键的锁。
    async_simple::Future<ErrorCode> AwaitDurable(uint64_t sequence);

    // 关停后拒绝新预留和提交，包括之前已保留槽位的调用。
    // 同时释放等待尚未落盘序号的调用。
    // 已接受的写入和回调继续完成，
    // 已覆盖的序号仍返回 OK。
    void CancelDurabilityWaits();

    bool IsAccepting() const;
    ErrorCode LastError() const;
    std::optional<OrderedOpLogWriterTerminalState> GetTerminalState() const;
    void SetTerminalCallback(TerminalCallback callback);
    // Called by the service only after installing this writer. Older writers
    // can no longer publish runtime metrics after this handoff.
    void ActivateRuntimeMetrics();
    void Start();
    virtual void Stop();

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake
