import Foundation

/// An error thrown by a distributed actor on the other side of the connection.
///
/// If the original error type is `Codable` and known to the caller (i.e. the distributed function
/// declares a typed `throws`), the original error is reconstructed and thrown instead of this wrapper.
public struct RemoteError: Error, Codable, Sendable, LocalizedError
{
    /// The mangled name of the original error type (if available).
    public let typeName: String?
    
    /// `String(describing:)` of the original error.
    public let description: String
    
    /// The JSON-encoded original error, if it was `Encodable`.
    public let encoded: Data?
    
    public var errorDescription: String? {
        "Remote: \(description)"
    }
    
    init(_ error: any Error)
    {
        self.typeName = _mangledTypeName(type(of: error))
        self.description = String(describing: error)
        
        if let encodable = error as? any Encodable {
            self.encoded = try? JSONEncoder().encode(encodable)
        } else {
            self.encoded = nil
        }
    }
    
    /// Attempts to reconstruct the original error as `type`. Returns `nil` if the type doesn't match or can't be decoded.
    func reconstructed<Err: Error>(as type: Err.Type) -> Err?
    {
        guard
            let encoded,
            let typeName,
            typeName == _mangledTypeName(type),
            let decodableType = type as? any Decodable.Type,
            let decoded = try? JSONDecoder().decode(decodableType, from: encoded)
        else {
            return nil
        }
        return decoded as? Err
    }
}
