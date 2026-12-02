public struct InvocationResponse<T>: Codable where T: Codable
{
    var error: RemoteError?
    var value: T?
}

extension InvocationResponse where T == Never
{
    public init(error: Swift.Error)
    {
        self.error = RemoteError(error)
    }
}

extension InvocationResponse where T == Never
{
    public init() {}
}
