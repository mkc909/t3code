const pending = new Set<{ readonly worktreePath: string }>();

export function hold(worktreePath: string): () => void {
  const script = { worktreePath };
  pending.add(script);
  return () => {
    pending.delete(script);
  };
}

export function worktreePaths(): ReadonlyArray<string> {
  return [...pending].map((script) => script.worktreePath);
}
