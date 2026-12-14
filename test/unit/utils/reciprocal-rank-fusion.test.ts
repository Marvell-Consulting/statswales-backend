import { reciprocalRankFusion } from '../../../src/utils/reciprocal-rank-fusion';

describe('reciprocalRankFusion', () => {
  it('gives each item the sum of 1 / (k + its rank) in each list, best first', () => {
    // a: 1/61 + 1/63, b: 1/62, c: 1/61, d: 1/62
    expect(
      reciprocalRankFusion(
        [
          ['a', 'b'],
          ['c', 'd', 'a']
        ],
        60
      )
    ).toEqual(['a', 'c', 'b', 'd']);
  });

  it('keeps the order of the earlier lists for items with the same score', () => {
    expect(reciprocalRankFusion([['a'], ['b']], 60)).toEqual(['a', 'b']);
    expect(reciprocalRankFusion([['b'], ['a']], 60)).toEqual(['b', 'a']);
  });

  it('lists each item once, and returns an empty list for empty lists', () => {
    expect(
      reciprocalRankFusion(
        [
          ['a', 'b'],
          ['b', 'a']
        ],
        60
      )
    ).toHaveLength(2);
    expect(reciprocalRankFusion([[], []], 60)).toEqual([]);
  });

  it('uses k = 60 by default', () => {
    // with k = 60, b (1/62 + 1/62) beats a (1/61); with k = 0, b (1/2 + 1/2) would only tie with a (1)
    expect(
      reciprocalRankFusion([
        ['a', 'b'],
        ['c', 'b']
      ])
    ).toEqual(['b', 'a', 'c']);
  });
});
