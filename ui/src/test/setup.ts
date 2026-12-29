import "@testing-library/jest-dom/vitest";
import { beforeEach } from "vitest";

// The project of the tests' data. How the console finds its project is project.test.tsx.
beforeEach(() => window.history.replaceState(null, "", "/?project=finance"));
