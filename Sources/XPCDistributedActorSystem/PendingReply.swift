@preconcurrency import XPC
import Synchronization

/// A one-shot continuation for an XPC reply that may be resumed by the reply handler, a timeout or task cancellation – whichever happens first.
final class PendingReply: Sendable
{
    private enum State {
        case idle
        case failedBeforeWaiting(any Error)
        case waiting(CheckedContinuation<xpc_object_t, any Error>, timeoutTask: Task<Void, Never>?)
        case done
    }
    
    private let state: Mutex<State> = .init(.idle)
    
    func wait(timeout: Duration?, start: @Sendable () -> Void) async throws -> xpc_object_t
    {
        try await withCheckedThrowingContinuation { continuation in
            let shouldStart: Bool = state.withLock { state in
                switch state {
                case .idle:
                    let timeoutTask: Task<Void, Never>? = timeout.map { timeout in
                        Task { [weak self] in
                            try? await Task.sleep(for: timeout)
                            self?.resume(throwing: XPCError(.timedOut))
                        }
                    }
                    state = .waiting(continuation, timeoutTask: timeoutTask)
                    return true
                case .failedBeforeWaiting(let error):
                    // Cancelled before we even started waiting
                    state = .done
                    continuation.resume(throwing: error)
                    return false
                case .waiting, .done:
                    fatalError("PendingReply can only be waited on once")
                }
            }
            if shouldStart {
                start()
            }
        }
    }
    
    func resume(returning message: sending xpc_object_t)
    {
        resume(with: .success(message))
    }
    
    func resume(throwing error: any Error)
    {
        resume(with: .failure(error))
    }
    
    private func resume(with result: sending Result<xpc_object_t, any Error>)
    {
        let waiting: (CheckedContinuation<xpc_object_t, any Error>, Task<Void, Never>?)? = state.withLock { state in
            switch state {
            case .idle:
                if case .failure(let error) = result {
                    state = .failedBeforeWaiting(error)
                }
                return nil
            case .waiting(let continuation, let timeoutTask):
                state = .done
                return (continuation, timeoutTask)
            case .failedBeforeWaiting, .done:
                return nil
            }
        }
        
        guard let (continuation, timeoutTask) = waiting else { return }
        timeoutTask?.cancel()
        continuation.resume(with: result)
    }
}
