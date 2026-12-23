let nextMermaidId = 0

export function createMermaidId() {
  return `brokerkit-mermaid-${nextMermaidId++}`
}
