# XPCDistributedActorSystem

An _experimental_ [DistributedActorSystem](https://developer.apple.com/documentation/distributed/distributedactorsystem) for Swift 6 that uses XPC as a transport layer.

# Supported platforms

Works on macOS only (because XPC support on iOS is extremely limited).

Designed for macOS 15, but might work on earlier versions.

# Known issues

* ⚠️ Experimental. There are unit tests and in-process end-to-end tests (over anonymous XPC connections), but use in production has – although successful – been limited.
* Actor IDs are simple sequential integers assigned per actor system. Both endpoints must agree on them (e.g. by creating the actors in a fixed order).
* The server side can only make calls back into the most recently connected client.

# Usage

Two example projects are included (for an XPC Service and a Launch Daemon). They are the best starting point to see how this system works.

To run the examples, you need to set your development team by duplicating the file `Config.xcconfig.template`, renaming it to `Config.xcconfig` and update it with your Development Team Identifier:
 
```
DEVELOPMENT_TEAM = <YOUR_DEVELOPMENT_TEAM_IDENTIFIER>
```

Short code sample:

### In the App:

```swift
import XPCDistributedActorSystem
import Calculator

// Set up the system (optionally with a timeout for remote calls)
let xpc = XPCDistributedActorSystem(mode: .connectingToXPCService(serviceName: yourServiceName), codeSigningRequirement: try .sameTeam, requestTimeout: .seconds(10))
let calculator = try Calculator.resolve(id: .init(1), using: xpc)

// Run function in the XPC service and print the result
let result = try await calculator.add(number1, number2)
print(result)

// When you're done with it
xpc.invalidate()
```

### In the XPC Service:

```swift
import XPCDistributedActorSystem
import Calculator

let system = XPCDistributedActorSystem(mode: .receivingConnections, codeSigningRequirement: try .sameTeam)
let calculator = Calculator(actorSystem: system)
let listener = try XPCServiceListener(actorSystem: system)
listener.run()
```

### Required project structure:

All the types referenced by the distributed actor need to be available to both XPC endpoints – and they have to be *absolutely* identical, because demangling for the distributed actor will fail otherwise.

The easiest way is to just put the distributed actor and all types required for its functionality inside a Library, and add that Library to both targets.

### Anonymous connections

Besides daemons and XPC services, a system can also listen on an anonymous connection and hand out an `XPCEndpoint` for others to connect to. This is what the tests use, and it works in-process:

```swift
let server = XPCDistributedActorSystem(mode: .receivingConnections, codeSigningRequirement: nil)
let listener = XPCAnonymousListener(actorSystem: server)
let client = XPCDistributedActorSystem(mode: .connectingToEndpoint(listener.endpoint), codeSigningRequirement: nil)
```

### Errors

If the remote actor throws a `Codable` error whose type exists on the calling side, the original error is reconstructed and thrown (regardless of whether the distributed function uses typed or untyped `throws`). Any other error arrives as `RemoteError`, which carries the original error's description.

Transport problems (connection invalid, interrupted, timed out, ...) are reported as `XPCError`.

# Security

* The *only* thing standing between a client and your daemon/service is the `CodeSigningRequirement`. Always pass one (`.sameTeam` is a good default) – `nil` lets *any* process invoke *any* distributed function on *any* live actor in the system.
* `.sameTeam` accepts peers signed by the same team with an Apple Development or Developer ID Application certificate, following Apple's [TN3127](https://developer.apple.com/documentation/technotes/tn3127-inside-code-signing-requirements) guidance. Use `.custom(_:)` for anything else.
* Error descriptions are sent to the client verbatim. Don't put secrets into error descriptions.
* The Launch Daemon example installs a daemon that runs as root and is kept alive. The sandboxed example app needs a `com.apple.security.temporary-exception.mach-lookup.global-name` entitlement to talk to it; temporary exceptions are not accepted on the Mac App Store.

# Ideas for the future

* Implement a way to share status with `@Observable`


# Contributing

Feel free to fork (see [license](LICENSE.txt)) or contribute.
