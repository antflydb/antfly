import { describe, expect, it } from "vitest";
import {
  conditionFromQuery,
  countConditions,
  emptyFilterGroup,
  filterProblem,
  groupFromQuery,
  newFilterCondition,
  queryFromCondition,
  queryFromGroup,
} from "./search-filters";

describe("a condition", () => {
  it.each([
    [{ match: "river", field: "title" }, "match"],
    [{ match_phrase: "cold river" }, "match_phrase"],
    [{ term: "river", field: "category" }, "term"],
    [{ prefix: "riv" }, "prefix"],
    [{ wildcard: "r*r" }, "wildcard"],
    [{ regexp: "r.+r" }, "regexp"],
    [{ term: "rivr", fuzziness: 2, field: "title" }, "fuzzy"],
    [{ query: "title:river" }, "query_string"],
    [
      { min: 10, inclusive_min: true, max: 20, inclusive_max: false, field: "words" },
      "numeric_range",
    ],
    [{ match_all: {} }, "match_all"],
    [{ match_none: {} }, "match_none"],
    [{ conjuncts: [{ term: "a" }, { term: "b" }] }, "all_of"],
    [{ disjuncts: [{ term: "a" }] }, "any_of"],
    [{ must: { conjuncts: [{ term: "a" }] }, must_not: { disjuncts: [{ term: "b" }] } }, "group"],
  ])("reads %j as %s and writes it back the same", (query, type) => {
    const condition = conditionFromQuery(query);
    expect(condition.type).toBe(type);
    expect(queryFromCondition(condition)).toEqual(query);
  });

  it.each([
    [{ match: "river", boost: 2 }],
    [{ geo_distance: "5km" }],
    [{ disjuncts: [{ term: "a" }], min: 2 }],
    [{ must: { conjuncts: [] }, boost: 1 }],
    [{ start: "2024-01-01", end: "2025-01-01", field: "day" }],
  ])("keeps %j, which the form has no fields for, as JSON", (query) => {
    const condition = conditionFromQuery(query);
    expect(condition.type).toBe("json");
    expect(queryFromCondition(condition)).toEqual(query);
  });

  it("reads the bounds a number range includes as the API does when it does not say", () => {
    const condition = conditionFromQuery({ min: 1, max: 5 });
    expect(condition.inclusiveMin).toBe(true);
    expect(condition.inclusiveMax).toBe(false);
  });
});

describe("a filter", () => {
  it("is nothing when it holds no conditions", () => {
    expect(queryFromGroup(emptyFilterGroup())).toBeNull();
    expect(groupFromQuery(undefined)).toEqual(emptyFilterGroup());
    expect(groupFromQuery({})).toEqual(emptyFilterGroup());
  });

  it("writes its three groups as the API takes them", () => {
    const group = emptyFilterGroup();
    group.must.push({ ...newFilterCondition("term"), value: "river", field: "category" });
    group.should.push({ ...newFilterCondition("match"), value: "cold" });
    group.mustNot.push({ ...newFilterCondition("prefix"), value: "dr" });
    expect(queryFromGroup(group)).toEqual({
      must: { conjuncts: [{ term: "river", field: "category" }] },
      should: { disjuncts: [{ match: "cold" }] },
      must_not: { disjuncts: [{ prefix: "dr" }] },
    });
    expect(queryFromGroup(groupFromQuery(queryFromGroup(group)))).toEqual(queryFromGroup(group));
  });

  it("writes a filter that is one condition back as that condition, until another is added", () => {
    const group = groupFromQuery({ query: "title:river" });
    expect(group.must).toHaveLength(1);
    expect(queryFromGroup(group)).toEqual({ query: "title:river" });
    group.must.push({ ...newFilterCondition("term"), value: "x" });
    expect(queryFromGroup(group)).toEqual({
      must: { conjuncts: [{ query: "title:river" }, { term: "x" }] },
    });
  });

  it("counts the conditions inside its groups", () => {
    expect(
      countConditions(
        groupFromQuery({
          must: {
            conjuncts: [{ term: "a" }, { should: { disjuncts: [{ term: "b" }, { term: "c" }] } }],
          },
        })
      )
    ).toBe(3);
  });

  it("says what a condition still needs", () => {
    const group = emptyFilterGroup();
    expect(filterProblem(group)).toBeNull();
    group.must.push(newFilterCondition("match"));
    expect(filterProblem(group)).toBe("Enter a value for every filter condition.");
    group.must = [newFilterCondition("numeric_range")];
    expect(filterProblem(group)).toBe("Enter a lowest or a highest number for every number range.");
    group.must = [{ ...newFilterCondition("numeric_range"), min: "ten" }];
    expect(filterProblem(group)).toBe("Enter the bounds of a number range as numbers.");
    group.must = [{ ...newFilterCondition("json"), json: "{" }];
    expect(filterProblem(group)).toBe("A filter condition written as JSON is not valid JSON.");
    const inner = emptyFilterGroup();
    inner.should.push(newFilterCondition("term"));
    group.must = [{ ...newFilterCondition("group"), group: inner }];
    expect(filterProblem(group)).toBe("Enter a value for every filter condition.");
  });
});
