import Foundation
import SwiftParser
import SwiftSyntax

private struct Signal: Encodable {
    let line: Int
    let kind: String
    let owner: String?
    let symbol: String
    let evidence: [String]
    var ownerOffset: Int? = nil
    var hasAssociatedValues: Bool? = nil
    var rawTypes: [String]? = nil
}

private struct FileScan: Encodable {
    let path: String
    let syntaxError: Bool
    let signals: [Signal]
    var error: String? = nil
}

private struct Owner: Hashable {
    let name: String
    let line: Int
    let offset: Int
}

private let branchFields: Set<String> = ["status", "state", "stage", "phase", "lifecycleState", "lifecycle_state"]
private let lifecycleCallbacks: Set<String> = ["task", "onDisappear", "onEnded", "cancel", "checkCancellation"]
private let identityWord = #"(?:(?:^|_)|(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z]))(?i:generation|epoch|token)(?=$|_|[A-Z])"#
private let phaseWord = #"(?:(?:^|_)|(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z]))(?i:phase|state|status|stage|lifecycle)(?=$|_|[A-Z])"#

private func referenceName(_ expression: ExprSyntax) -> String? {
    if let reference = expression.as(DeclReferenceExprSyntax.self) {
        return reference.baseName.text
    }
    if let member = expression.as(MemberAccessExprSyntax.self) {
        return member.declName.baseName.text
    }
    if let tuple = expression.as(TupleExprSyntax.self), tuple.elements.count == 1,
        let element = tuple.elements.first, element.label == nil, element.trailingComma == nil
    {
        return referenceName(element.expression)
    }
    return nil
}

private func typeName(_ type: TypeSyntax) -> String? {
    if let optional = type.as(OptionalTypeSyntax.self) {
        return typeName(optional.wrappedType)
    }
    if let optional = type.as(ImplicitlyUnwrappedOptionalTypeSyntax.self) {
        return typeName(optional.wrappedType)
    }
    return type.as(IdentifierTypeSyntax.self)?.name.text ?? type.as(MemberTypeSyntax.self)?.name.text
}

private func isStored(_ binding: PatternBindingSyntax) -> Bool {
    guard let block = binding.accessorBlock else { return true }
    guard let accessors = block.accessors.as(AccessorDeclListSyntax.self) else { return false }
    return accessors.allSatisfy {
        $0.accessorSpecifier.text == "willSet" || $0.accessorSpecifier.text == "didSet"
    }
}

private func enumCases(_ members: MemberBlockItemListSyntax) -> [EnumCaseElementSyntax] {
    var cases: [EnumCaseElementSyntax] = []
    for member in members {
        if let declaration = member.decl.as(EnumCaseDeclSyntax.self) {
            cases.append(contentsOf: declaration.elements)
        } else if let condition = member.decl.as(IfConfigDeclSyntax.self) {
            for clause in condition.clauses {
                if let declarations = clause.elements?.as(MemberBlockItemListSyntax.self) {
                    cases.append(contentsOf: enumCases(declarations))
                }
            }
        }
    }
    return cases
}

private func switchLabels(_ cases: SwitchCaseListSyntax) -> [SwitchCaseLabelSyntax] {
    var labels: [SwitchCaseLabelSyntax] = []
    for item in cases {
        if let label = item.as(SwitchCaseSyntax.self)?.label.as(SwitchCaseLabelSyntax.self) {
            labels.append(label)
        } else if let condition = item.as(IfConfigDeclSyntax.self) {
            for clause in condition.clauses {
                if let nestedCases = clause.elements?.as(SwitchCaseListSyntax.self) {
                    labels.append(contentsOf: switchLabels(nestedCases))
                }
            }
        }
    }
    return labels
}

private final class StateSignalVisitor: SyntaxVisitor {
    private let converter: SourceLocationConverter
    private var directSignals: [Signal] = []
    private var ownerEvidence: [Owner: Set<String>] = [:]

    init(converter: SourceLocationConverter) {
        self.converter = converter
        super.init(viewMode: .sourceAccurate)
    }

    var signals: [Signal] {
        let ownerSignals = ownerEvidence.sorted { $0.key.offset < $1.key.offset }.map { owner, evidence in
            Signal(
                line: owner.line, kind: "owner_signal", owner: owner.name, symbol: owner.name,
                evidence: evidence.sorted(), ownerOffset: owner.offset
            )
        }
        return directSignals + ownerSignals
    }

    private func line(_ node: some SyntaxProtocol) -> Int {
        converter.location(for: node.positionAfterSkippingLeadingTrivia).line
    }

    private func stateOwnerName(_ node: Syntax) -> String? {
        node.as(ClassDeclSyntax.self)?.name.text
            ?? node.as(StructDeclSyntax.self)?.name.text
            ?? node.as(ActorDeclSyntax.self)?.name.text
    }

    private func otherTypeName(_ node: Syntax) -> String? {
        node.as(EnumDeclSyntax.self)?.name.text
            ?? node.as(ExtensionDeclSyntax.self)?.extendedType.trimmedDescription
            ?? node.as(ProtocolDeclSyntax.self)?.name.text
    }

    private func owner(of node: some SyntaxProtocol) -> Owner? {
        var parent = node.parent
        while let current = parent {
            if let name = stateOwnerName(current) {
                return Owner(name: name, line: line(current), offset: current.positionAfterSkippingLeadingTrivia.utf8Offset)
            }
            if otherTypeName(current) != nil { return nil }
            parent = current.parent
        }
        return nil
    }

    private func switchSymbol(_ node: SwitchExprSyntax) -> String {
        var names: [String] = []
        var parent = node.parent
        while let current = parent {
            if let name = stateOwnerName(current) ?? otherTypeName(current) {
                names.append(name)
                break
            }
            if let function = current.as(FunctionDeclSyntax.self) {
                names.append(function.name.text)
            }
            parent = current.parent
        }
        return names.isEmpty ? node.subject.trimmedDescription : names.reversed().joined(separator: ".")
    }

    override func visit(_ node: EnumDeclSyntax) -> SyntaxVisitorContinueKind {
        let cases = enumCases(node.memberBlock.members)
        if cases.count >= 2 {
            directSignals.append(Signal(
                line: line(node), kind: "enum_decl", owner: owner(of: node)?.name, symbol: node.name.text,
                evidence: cases.map { $0.name.text },
                hasAssociatedValues: cases.contains { $0.parameterClause != nil },
                rawTypes: node.inheritanceClause?.inheritedTypes.map { $0.type.trimmedDescription } ?? []
            ))
        }
        return .visitChildren
    }

    override func visit(_ node: SwitchExprSyntax) -> SyntaxVisitorContinueKind {
        guard let field = referenceName(node.subject), branchFields.contains(field) else {
            return .visitChildren
        }
        let labels = switchLabels(node.cases)
        if labels.count >= 2 {
            directSignals.append(Signal(
                line: line(node), kind: "switch_expr", owner: owner(of: node)?.name, symbol: switchSymbol(node),
                evidence: labels.map { $0.caseItems.trimmedDescription }
            ))
        }
        return .visitChildren
    }

    override func visit(_ node: VariableDeclSyntax) -> SyntaxVisitorContinueKind {
        guard node.bindingSpecifier.text == "var", node.parent?.is(MemberBlockItemSyntax.self) == true,
            let owner = owner(of: node)
        else { return .visitChildren }

        for binding in node.bindings {
            guard isStored(binding), let name = binding.pattern.as(IdentifierPatternSyntax.self)?.identifier.text else {
                continue
            }
            let type = binding.typeAnnotation.flatMap { typeName($0.type) }
            let initializer = binding.initializer?.value
            let constructor = initializer?.as(FunctionCallExprSyntax.self).flatMap { referenceName($0.calledExpression) }
            let category: String
            if type == "Task" {
                category = "taskHandle"
            } else if type == "Bool" || initializer?.is(BooleanLiteralExprSyntax.self) == true {
                category = "bool"
            } else if type == "UUID" || constructor == "UUID" || name.range(of: identityWord, options: .regularExpression) != nil {
                category = "identity"
            } else if [name, type ?? ""].contains(where: { $0.range(of: phaseWord, options: .regularExpression) != nil }) {
                category = "phase"
            } else {
                continue
            }
            ownerEvidence[owner, default: []].insert("\(category):\(name)")
        }
        return .visitChildren
    }

    override func visit(_ node: FunctionCallExprSyntax) -> SyntaxVisitorContinueKind {
        if let member = node.calledExpression.as(MemberAccessExprSyntax.self),
            lifecycleCallbacks.contains(member.declName.baseName.text), let owner = owner(of: node)
        {
            ownerEvidence[owner, default: []].insert("callback:.\(member.declName.baseName.text)")
        } else if referenceName(node.calledExpression) == "Task", let owner = owner(of: node) {
            ownerEvidence[owner, default: []].insert("task:Task")
        }
        return .visitChildren
    }
}

private func scan(_ path: String) -> FileScan {
    let source: String
    do {
        source = try String(contentsOfFile: path, encoding: .utf8)
    } catch {
        return FileScan(path: path, syntaxError: false, signals: [], error: String(describing: error))
    }
    let tree = Parser.parse(source: source)
    guard !tree.hasError else {
        return FileScan(path: path, syntaxError: true, signals: [])
    }
    let visitor = StateSignalVisitor(converter: SourceLocationConverter(fileName: path, tree: tree))
    visitor.walk(tree)
    return FileScan(path: path, syntaxError: false, signals: visitor.signals)
}

private enum InputError: Error {
    case invalidArguments
}

private func pathsFromInput() throws -> [String] {
    let input = try FileHandle.standardInput.readToEnd() ?? Data()
    switch Array(CommandLine.arguments.dropFirst()) {
    case ["--paths-json"]:
        return try JSONDecoder().decode([String].self, from: input)
    case ["--null"]:
        return input.split(separator: 0).map { String(decoding: $0, as: UTF8.self) }
    case []:
        return String(decoding: input, as: UTF8.self).split(whereSeparator: \.isNewline).map(String.init)
    default:
        throw InputError.invalidArguments
    }
}

do {
    let paths = try pathsFromInput()
    try FileHandle.standardOutput.write(contentsOf: JSONEncoder().encode(paths.map(scan)))
} catch {
    FileHandle.standardError.write(Data("SwiftSyntax scanner: \(error)\n".utf8))
    exit(EXIT_FAILURE)
}
