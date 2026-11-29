import Foundation

/// The one line `myce invite` prints on a fleet machine:
/// `printf %s '<base64 script>' | base64 -d | sh -s --`, optionally followed
/// by plain flags. The menu runs only a line of exactly that shape whose
/// script enrolls a worker, so a mistaken paste never runs as a command.
public enum JoinLine {
    public static func validate(_ text: String) -> Bool {
        let line = text.trimmingCharacters(in: .whitespacesAndNewlines)
        guard !line.contains("\n") else { return false }
        let prefix = "printf %s '"
        let middle = "' | base64 -d | sh -s --"
        guard line.hasPrefix(prefix),
              let end = line.range(of: middle, range: line.index(line.startIndex, offsetBy: prefix.count)..<line.endIndex)
        else { return false }
        let payload = String(line[line.index(line.startIndex, offsetBy: prefix.count)..<end.lowerBound])
        let flags = line[end.upperBound...].split(separator: " ")
        guard flags.allSatisfy({ $0.range(of: #"^--[a-z][a-z0-9-]*(=[A-Za-z0-9._/-]+)?$"#, options: .regularExpression) != nil }),
              payload.range(of: #"^[A-Za-z0-9+/]+=*$"#, options: .regularExpression) != nil,
              let data = Data(base64Encoded: payload),
              let script = String(data: data, encoding: .utf8)
        else { return false }
        return script.contains(" install worker --enroll ")
    }
}
