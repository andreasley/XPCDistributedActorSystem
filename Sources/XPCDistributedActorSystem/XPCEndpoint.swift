@preconcurrency import XPC

/// A handle to an anonymous listener (see `XPCAnonymousListener`). Hand it to another party to let it connect
/// without going through a named Mach service or a bundled XPC service.
public struct XPCEndpoint: @unchecked Sendable
{
    let raw: xpc_endpoint_t
    
    init(raw: xpc_endpoint_t)
    {
        self.raw = raw
    }
}
