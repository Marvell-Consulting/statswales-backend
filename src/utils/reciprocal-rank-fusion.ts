// Merges ranked lists of ids into one by reciprocal rank fusion: each id scores 1 / (k + its rank) in each list it is
// in, ranks counting from 1, and the ids are returned best first. Ids with the same score keep the order in which the
// lists first give them. k = 60 is the usual choice, and is what the search trial used.
export const reciprocalRankFusion = (lists: string[][], k = 60): string[] => {
  const scores = new Map<string, number>();
  for (const list of lists) {
    list.forEach((id, i) => scores.set(id, (scores.get(id) ?? 0) + 1 / (k + i + 1)));
  }
  // Map keeps the order in which ids were first set, and sort is stable
  return [...scores].sort((a, b) => b[1] - a[1]).map(([id]) => id);
};
