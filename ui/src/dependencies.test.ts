/**
 * Permutations of the schedule dependency builder.
 *
 * `buildDependency` turns a row of form state into the condition the Master
 * stores, and the three kinds diverge sharply: a signal ignores run predicates
 * entirely, a group applies them to every schedule carrying the name, and a job
 * applies them to one upstream. Getting a kind wrong produces a schedule that
 * fires at the wrong time rather than an error, so each path is asserted
 * rather than sampled.
 */

import { describe, expect, it } from "vitest";

import { buildDependency, buildEventTriggers } from "./App";

type Row = Parameters<typeof buildDependency>[0];

const row = (overrides: Partial<Row> = {}): Row => ({
  kind: "JOB",
  job_id: "upstream-ledger",
  named_token: "",
  group_id: "",
  condition: "SUCCESS",
  exit_codes: "",
  lookback_seconds: "",
  ...overrides,
} as Row);

const CONDITIONS = ["SUCCESS", "FAILURE", "COMPLETION", "ALWAYS"] as const;

describe("job conditions", () => {
  it.each(CONDITIONS)("carries condition %s to the upstream job", (condition) => {
    const built = buildDependency(row({ condition } as Partial<Row>));
    expect(built).toMatchObject({ job_id: "upstream-ledger", condition, cross_project: false });
  });

  it("trims the upstream job id", () => {
    expect(buildDependency(row({ job_id: "  upstream-ledger  " }))).toMatchObject({
      job_id: "upstream-ledger",
    });
  });

  it("refuses a job condition with no upstream", () => {
    expect(() => buildDependency(row({ job_id: "   " }))).toThrow(/upstream job/);
  });
});

describe("exit codes", () => {
  it.each([
    ["single", "0", [0]],
    ["several", "0,1,2", [0, 1, 2]],
    ["spaced", " 0 , 137 ", [0, 137]],
    ["empty", "", []],
    ["trailing separator", "0,", [0]],
    ["negative", "-1", [-1]],
  ])("%s parses to the expected list", (_label, input, expected) => {
    expect(buildDependency(row({ exit_codes: input as string })).exit_codes).toEqual(expected);
  });

  it.each(["abc", "1,abc", "1.5"])("refuses %s as a non-integer", (input) => {
    expect(() => buildDependency(row({ exit_codes: input }))).toThrow(/integers/);
  });
});

describe("lookback", () => {
  it("is omitted when blank, so the Master keeps its default", () => {
    expect(buildDependency(row({ lookback_seconds: "" }))).not.toHaveProperty("lookback_seconds");
  });

  it.each([
    ["3600", 3600],
    ["  900  ", 900],
    ["0", 0],
  ])("%s becomes a number", (input, expected) => {
    expect(buildDependency(row({ lookback_seconds: input })).lookback_seconds).toBe(expected);
  });
});

describe("signal conditions", () => {
  it("matches by token and drops run predicates entirely", () => {
    const built = buildDependency(row({
      kind: "SIGNAL",
      named_token: "finance.fx.published",
      condition: "FAILURE",
      exit_codes: "1,2",
      lookback_seconds: "600",
    } as Partial<Row>));

    expect(built).toEqual({
      condition: "SUCCESS",
      named_token: "finance.fx.published",
      cross_project: false,
      exit_codes: [],
    });
    // A raised signal has no run to predicate on, so nothing above leaks through.
    expect(built).not.toHaveProperty("lookback_seconds");
    expect(built).not.toHaveProperty("job_id");
  });

  it("trims the token", () => {
    expect(buildDependency(row({ kind: "SIGNAL", named_token: "  fx  " } as Partial<Row>)))
      .toMatchObject({ named_token: "fx" });
  });

  it("refuses a signal with no token", () => {
    expect(() => buildDependency(row({ kind: "SIGNAL", named_token: "  " } as Partial<Row>)))
      .toThrow(/token/);
  });
});

describe("group conditions", () => {
  it.each(CONDITIONS)("applies condition %s to the whole group", (condition) => {
    const built = buildDependency(row({
      kind: "GROUP", group_id: "hello-extracts", condition,
    } as Partial<Row>));
    expect(built).toMatchObject({ group_id: "hello-extracts", condition });
    expect(built).not.toHaveProperty("job_id");
  });

  it("keeps run predicates, unlike a signal", () => {
    const built = buildDependency(row({
      kind: "GROUP", group_id: "extracts", exit_codes: "0,1", lookback_seconds: "120",
    } as Partial<Row>));
    expect(built.exit_codes).toEqual([0, 1]);
    expect(built.lookback_seconds).toBe(120);
  });

  it("refuses a group condition with no name", () => {
    expect(() => buildDependency(row({ kind: "GROUP", group_id: " " } as Partial<Row>)))
      .toThrow(/group/);
  });
});

describe("event triggers", () => {
  it.each([
    ["one key", ["finance.fx.published"], 1],
    ["several keys", ["a", "b", "c"], 3],
    ["blanks are dropped", ["a", "", "  "], 1],
  ])("%s", (_label, keys, expected) => {
    expect(buildEventTriggers(keys as string[])).toHaveLength(expected);
  });

  // Rejected rather than collapsed: a repeated key is a mistake in the form,
  // and silently deduping it would hide that the operator meant two triggers.
  it.each([
    ["exact duplicates", ["a", "a"]],
    ["duplicates after trimming", ["a", " a "]],
  ])("refuses %s", (_label, keys) => {
    expect(() => buildEventTriggers(keys as string[])).toThrow(/dupl|once|Event/i);
  });

  it.each([
    ["an empty list", []],
    ["only blanks", ["", "  "]],
  ])("refuses %s, because a trigger with no key never fires", (_label, keys) => {
    expect(() => buildEventTriggers(keys as string[])).toThrow(/at least one/);
  });

  it("emits the shape the Master stores", () => {
    expect(buildEventTriggers(["finance.fx.published"])).toEqual([
      { event_key: "finance.fx.published" },
    ]);
  });
});
