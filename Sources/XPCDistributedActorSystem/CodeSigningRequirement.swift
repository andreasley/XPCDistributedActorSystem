import Security
import Foundation

public struct CodeSigningRequirement: Sendable
{
    enum Error: Swift.Error, LocalizedError {
        case invalidRequirement
        
        var errorDescription: String? {
            switch self {
            case .invalidRequirement:
                return "Invalid code signing requirement."
            }
        }
    }
    
    /// Accepts peers signed by the same development team as the current process, with a certificate issued through
    /// the Apple Developer Program (Apple Development or Developer ID Application). Following Apple's guidance (TN3127),
    /// the certificate type is checked explicitly instead of relying on the team ID in the leaf's OU alone.
    public static var sameTeam: CodeSigningRequirement {
        get throws {
            let teamID = try SigningInformationExtractor.getCurrentTeamID()
            return try sameTeam(teamID)
        }
    }
    
    /// Like `sameTeam`, but for an explicit team identifier.
    public static func sameTeam(_ teamID: String) throws -> CodeSigningRequirement
    {
        let requirement = """
            anchor apple generic and certificate leaf[subject.OU] = "\(teamID)" and (\
            certificate leaf[field.1.2.840.113635.100.6.1.12] /* Apple Development */ or \
            (certificate 1[field.1.2.840.113635.100.6.2.6] /* Developer ID CA */ and \
            certificate leaf[field.1.2.840.113635.100.6.1.13] /* Developer ID Application */))
            """
        return try custom(requirement)
    }
    
    public static let none: CodeSigningRequirement? = nil
    
    public static func custom(_ requirement: String) throws -> CodeSigningRequirement
    {
        var requirementRef: SecRequirement?
        let status = SecRequirementCreateWithString(requirement as CFString, SecCSFlags(), &requirementRef)
        
        guard status == errSecSuccess else {
            throw Error.invalidRequirement
        }
            
        return .init(requirement: requirement)
    }
    
    let requirement: String
    
    init(requirement: String)
    {
        self.requirement = requirement
    }
}
