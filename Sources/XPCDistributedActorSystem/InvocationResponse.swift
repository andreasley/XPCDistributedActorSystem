public struct InvocationResponse<T>: Codable where T: Codable
{
    var error: RemoteError?
    var value: T?
    
    init(value: T)
    {
        self.error = nil
        self.value = value
    }
    
    // Deliberately labelled differently from `init(error: Swift.Error)` below: with the same label, Swift resolves
    // `self.init(error: RemoteError(error))` to the `Swift.Error` overload, which recurses forever.
    private init(remoteError: RemoteError?)
    {
        self.error = remoteError
        self.value = nil
    }
    
    // Codable is implemented by hand because the synthesized version uses `encodeIfPresent`/`decodeIfPresent`,
    // which can't tell "no value" apart from "a value that is nil" when `T` is itself an Optional
    // (e.g. a distributed function returning `Int?` that returns nil).
    
    private enum CodingKeys: String, CodingKey {
        case error
        case value
    }
    
    public init(from decoder: any Decoder) throws
    {
        let container = try decoder.container(keyedBy: CodingKeys.self)
        self.error = try container.decodeIfPresent(RemoteError.self, forKey: .error)
        self.value = container.contains(.value) ? try container.decode(T.self, forKey: .value) : nil
    }
    
    public func encode(to encoder: any Encoder) throws
    {
        var container = encoder.container(keyedBy: CodingKeys.self)
        try container.encodeIfPresent(error, forKey: .error)
        if let value {
            try container.encode(value, forKey: .value)
        }
    }
}

extension InvocationResponse where T == Never
{
    public init(error: Swift.Error)
    {
        self.init(remoteError: RemoteError(error))
    }
    
    public init()
    {
        self.init(remoteError: nil)
    }
}
