import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { App } from "./App";

const config = globalThis as Record<string, unknown>;
let paths: string[];

beforeEach(() => {
  paths = [];
  window.history.replaceState(null, "", "/");
  vi.spyOn(globalThis, "fetch").mockImplementation(async (input) => {
    paths.push(String(input));
    return new Response(String(input).includes("/child-airflows/") ? '{"children": []}' : "[]", { status: 200, headers: { "Content-Type": "application/json" } });
  });
});
afterEach(() => { cleanup(); vi.restoreAllMocks(); vi.unstubAllEnvs(); delete config.__ARTIO_ORCHESTRA_CONFIG__; });

const asked = async (project: string) => {
  await waitFor(() => expect(paths.length).toBeGreaterThanOrEqual(11));
  expect(paths.every((path) => path.startsWith(`/api/projects/${project}/`))).toBe(true);
  expect(screen.getByLabelText("Project")).toHaveValue(project);
};

describe("the project the console opens", () => {
  it("is the deployment's, when the address names none", async () => {
    config.__ARTIO_ORCHESTRA_CONFIG__ = { project: "retail-banking" };
    render(<App />);
    await asked("retail-banking");
  });

  it("is the development server's, when it was given one", async () => {
    vi.stubEnv("VITE_ARTIO_ORCHESTRA_PROJECT", "retail-banking");
    render(<App />);
    await asked("retail-banking");
  });

  it("is the one in the address before the deployment's", async () => {
    config.__ARTIO_ORCHESTRA_CONFIG__ = { project: "retail-banking" };
    window.history.replaceState(null, "", "/?project=treasury");
    render(<App />);
    await asked("treasury");
  });

  it("is asked for when nothing names one, and stays in the address", async () => {
    render(<App />);
    expect(screen.getByText(/Enter a project above/)).toBeInTheDocument();
    expect(screen.getByText("No project chosen")).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Refresh" }));
    expect(paths).toEqual([]);

    fireEvent.change(screen.getByLabelText("Project"), { target: { value: " treasury " } });
    fireEvent.click(screen.getByRole("button", { name: "Apply" }));
    await asked("treasury");
    expect(window.location.search).toBe("?project=treasury");
  });
});
