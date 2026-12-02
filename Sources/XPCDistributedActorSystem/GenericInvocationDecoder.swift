import Distributed
import Foundation

public struct GenericInvocationDecoder: DistributedTargetInvocationDecoder
{
    enum Error : Swift.Error {
        case notEnoughArguments
    }
    
    public typealias SerializationRequirement = any Codable
    
    private let request: InvocationRequest
    private var argumentsIterator: Array<Data>.Iterator
    
    // One decoder per invocation: it carries the actor system in its `userInfo`, so it can't be shared between systems or concurrent invocations.
    private let decoder: JSONDecoder

    init(system: any DistributedActorSystem, request: InvocationRequest)
    {
        self.argumentsIterator = request.arguments.makeIterator()
        self.request = request
        self.decoder = JSONDecoder()
        self.decoder.userInfo[.actorSystemKey] = system
    }
    
    public mutating func decodeNextArgument<Argument: Codable>() throws -> Argument
    {
        guard let data = argumentsIterator.next() else {
            throw Error.notEnoughArguments
            }
        return try decoder.decode(Argument.self, from: data)
    }

    public mutating func decodeGenericSubstitutions() throws -> [Any.Type]
    {
        self.request.genericSubstitutions.compactMap({ _typeByName($0) })
    }

    public mutating func decodeErrorType() throws -> (Any.Type)?
    {
        guard let errorTypeMangled = self.request.errorType else { return nil }
        return _typeByName(errorTypeMangled)
    }

    public mutating func decodeReturnType() throws -> (Any.Type)?
    {
        guard let returnTypeMangled = self.request.returnType else { return nil }
        return _typeByName(returnTypeMangled)
    }
}
