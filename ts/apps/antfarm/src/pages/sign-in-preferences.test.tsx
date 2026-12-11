import { cleanup, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import { MemoryRouter, Route, Routes, useLocation } from "react-router-dom";
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { Console } from "@/components/layout/console";
import { setDensity } from "@/hooks/use-density";
import { ApiRequestError } from "@/lib/api-request";
import { PreferencesPage } from "./PreferencesPage";
import { SignInPage } from "./SignInPage";

const auth = vi.hoisted(() => ({
  authEnabled: true as boolean | null,
  isAuthenticated: false,
  login: vi.fn(),
}));
vi.mock("@/hooks/use-auth", () => ({ useAuth: () => auth }));

const theme = vi.hoisted(() => ({ theme: "system", setTheme: vi.fn() }));
vi.mock("@/hooks/use-theme", () => ({ useTheme: () => theme }));

const generator = vi.hoisted(() => ({
  dashboardGenerator: null as unknown,
  setDashboardGenerator: vi.fn(),
}));
vi.mock("@/hooks/use-generator-preference", () => ({ useGeneratorPreference: () => generator }));
vi.mock("@/components/playground/GeneratorSelector", () => ({
  GENERATOR_DEFAULT_CONFIG: { provider: "openai", model: "gpt-test" },
  GeneratorSelector: ({
    value,
    onChange,
  }: {
    value: unknown;
    onChange: (value: unknown) => void;
  }) => (
    <div>
      <output data-testid="generator">{value ? JSON.stringify(value) : "server default"}</output>
      <button type="button" onClick={() => onChange({ provider: "openai", model: "gpt-test" })}>
        Choose a generator
      </button>
    </div>
  ),
}));

const apiConfig = vi.hoisted(() => ({
  apiUrl: "/db/v1",
  inferenceApiUrl: "",
  setApiUrl: vi.fn(),
  setInferenceApiUrl: vi.fn(),
  resetToDefault: vi.fn(),
  resetInferenceApiUrl: vi.fn(),
}));
vi.mock("@/hooks/use-api-config", () => ({ useApiConfig: () => apiConfig }));

const runtime = vi.hoisted(() => ({ config: {} as { apiUrl?: string; inferenceApiUrl?: string } }));
vi.mock("@/runtime-config", async (original) => ({
  ...(await original<typeof import("@/runtime-config")>()),
  getAntfarmRuntimeConfig: () => runtime.config,
}));

const toast = vi.hoisted(() => ({ success: vi.fn(), error: vi.fn() }));
vi.mock("@antfly/design-system", async (original) => ({
  ...(await original<typeof import("@antfly/design-system")>()),
  toast,
}));

beforeAll(() => {
  // Radix Select measures and scrolls, which jsdom does not do.
  Element.prototype.scrollIntoView ??= () => {};
  Element.prototype.hasPointerCapture ??= () => false;
  Element.prototype.releasePointerCapture ??= () => {};
  window.matchMedia ??= ((query: string) => ({
    matches: false,
    media: query,
    addEventListener: () => {},
    removeEventListener: () => {},
    addListener: () => {},
    removeListener: () => {},
    dispatchEvent: () => false,
    onchange: null,
  })) as typeof window.matchMedia;
  globalThis.ResizeObserver ??= class {
    observe() {}
    unobserve() {}
    disconnect() {}
  };
});

beforeEach(() => {
  auth.authEnabled = true;
  auth.isAuthenticated = false;
  auth.login.mockReset();
  theme.theme = "system";
  theme.setTheme.mockClear();
  generator.dashboardGenerator = null;
  generator.setDashboardGenerator.mockClear();
  Object.assign(apiConfig, { apiUrl: "/db/v1", inferenceApiUrl: "" });
  for (const spy of [
    apiConfig.setApiUrl,
    apiConfig.setInferenceApiUrl,
    apiConfig.resetToDefault,
    apiConfig.resetInferenceApiUrl,
    toast.success,
  ]) {
    spy.mockClear();
  }
  runtime.config = {};
  localStorage.clear();
  setDensity("default");
});

afterEach(cleanup);

function Address() {
  const { pathname, search } = useLocation();
  return <output data-testid="address">{`${pathname}${search}`}</output>;
}

function address(): string {
  return screen.getByTestId("address").textContent ?? "";
}

function open(at: string | { pathname: string; state: unknown }) {
  return render(
    <MemoryRouter initialEntries={[at]}>
      <Console>
        <Routes>
          <Route path="/login" element={<SignInPage />} />
          <Route path="/preferences" element={<PreferencesPage />} />
          <Route path="*" element={<p>Inside the console</p>} />
        </Routes>
        <Address />
      </Console>
    </MemoryRouter>
  );
}

describe("Sign in", () => {
  it("stands outside the sidebar, with the product name, one title and one sentence", () => {
    open("/login");
    expect(screen.getByText("Antfarm")).toBeTruthy();
    expect(screen.getByRole("heading", { level: 1, name: "Sign in to Antfly" })).toBeTruthy();
    expect(
      screen.getByText("Enter the username and the password of your account on this instance.")
    ).toBeTruthy();
    expect(screen.queryByRole("navigation")).toBeNull();
  });

  it("holds one short form: a username, a hidden password, one button and the hint", () => {
    open("/login");
    const form = screen.getByRole("form", { name: "Sign in to Antfly" });
    expect(within(form).getByLabelText("Username").getAttribute("autocomplete")).toBe("username");
    const password = within(form).getByLabelText("Password");
    expect(password.getAttribute("type")).toBe("password");
    expect(password.getAttribute("autocomplete")).toBe("current-password");
    fireEvent.click(within(form).getByRole("checkbox", { name: "Show password" }));
    expect(password.getAttribute("type")).toBe("text");
    // The form's submit is the page's only button.
    expect(screen.getAllByRole("button").map((button) => button.textContent)).toEqual(["Sign in"]);
    expect(
      screen.getByText(
        "On a new server the first account is admin, with the password set in ANTFLY_BOOTSTRAP_ADMIN_PASSWORD."
      )
    ).toBeTruthy();
  });

  it("puts the caret in the username when the page opens", () => {
    open("/login");
    expect(document.activeElement).toBe(screen.getByLabelText("Username"));
  });

  it("signs in and goes to the first page", async () => {
    auth.login.mockResolvedValue(undefined);
    open("/login");
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: " admin " } });
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "s3cret" } });
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));
    await waitFor(() => expect(address()).toBe("/"));
    expect(auth.login).toHaveBeenCalledWith("admin", "s3cret");
  });

  it("returns to the address the person asked for, with its query", async () => {
    auth.login.mockResolvedValue(undefined);
    open({
      pathname: "/login",
      state: { from: { pathname: "/secrets", search: "?sort=name" } },
    });
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: "admin" } });
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "s3cret" } });
    fireEvent.submit(screen.getByRole("form", { name: "Sign in to Antfly" }));
    await waitFor(() => expect(address()).toBe("/secrets?sort=name"));
  });

  it("says a refusal in an alert above the form, and keeps the form as it was filled in", async () => {
    auth.login.mockRejectedValue(new ApiRequestError("HTTP 401", 401));
    open("/login");
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: "admin" } });
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "wrong" } });
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));
    const alert = await screen.findByRole("alert");
    expect(alert.textContent).toBe("The username or the password is not right.");
    const form = screen.getByRole("form", { name: "Sign in to Antfly" });
    expect(
      alert.compareDocumentPosition(within(form).getByLabelText("Username")) &
        Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeTruthy();
    expect(screen.getByLabelText("Username")).toHaveProperty("value", "admin");
    expect(screen.getByLabelText("Password")).toHaveProperty("value", "wrong");
    expect(address()).toBe("/login");
    await waitFor(() =>
      expect(screen.getByRole("button", { name: "Sign in" })).toHaveProperty("disabled", false)
    );
  });

  it("says the server could not be reached when no answer came", async () => {
    auth.login.mockRejectedValue(new ApiRequestError("unreachable", null));
    open("/login");
    fireEvent.change(screen.getByLabelText("Username"), { target: { value: "admin" } });
    fireEvent.change(screen.getByLabelText("Password"), { target: { value: "s3cret" } });
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));
    const alert = (await screen.findByRole("alert")).textContent ?? "";
    expect(alert).toContain("No Antfly server answered at ");
    expect(alert).toContain("/auth/v1");
    expect(alert).toContain("./antfly standalone");
  });

  it("asks for what is missing without asking the server", () => {
    open("/login");
    fireEvent.click(screen.getByRole("button", { name: "Sign in" }));
    expect(screen.getByRole("alert").textContent).toBe("Enter your username and your password.");
    expect(auth.login).not.toHaveBeenCalled();
  });

  it("shows a skeleton until the server has said whether it asks for sign-in", () => {
    auth.authEnabled = null;
    open("/login");
    expect(screen.getByRole("heading", { level: 1, name: "Sign in to Antfly" })).toBeTruthy();
    expect(screen.queryByLabelText("Username")).toBeNull();
    expect(screen.queryByRole("button")).toBeNull();
  });

  it("is passed over when the server has sign-in off", () => {
    auth.authEnabled = false;
    auth.isAuthenticated = true;
    open("/login");
    expect(address()).toBe("/");
    expect(screen.getByText("Inside the console")).toBeTruthy();
  });

  it("is passed over by a person who has already signed in", () => {
    auth.isAuthenticated = true;
    open({ pathname: "/login", state: { from: { pathname: "/users" } } });
    expect(address()).toBe("/users");
  });
});

describe("Preferences", () => {
  function section(name: string): HTMLElement {
    return screen.getByRole("heading", { level: 2, name }).closest("section") as HTMLElement;
  }

  async function choose(field: HTMLElement, option: string) {
    fireEvent.click(field);
    fireEvent.click(await screen.findByRole("option", { name: option }));
  }

  it("is a settings page with three sections, each with its own Save", () => {
    open("/preferences");
    expect(screen.getByRole("heading", { level: 1, name: "Preferences" })).toBeTruthy();
    expect(
      screen.getAllByRole("heading", { level: 2 }).map((heading) => heading.textContent)
    ).toEqual(["Appearance", "Default generator", "API"]);
    for (const save of ["Save appearance", "Save generator", "Save API addresses"]) {
      expect(screen.getByRole("button", { name: save })).toHaveProperty("disabled", true);
    }
    // A page that is not below an object has no way back.
    expect(screen.queryByRole("link", { name: /Back to/ })).toBeNull();
  });

  it("saves the theme and the density together, and only when Save is pressed", async () => {
    open("/preferences");
    const appearance = section("Appearance");
    await choose(within(appearance).getByRole("combobox", { name: "Theme" }), "Dark");
    await choose(within(appearance).getByRole("combobox", { name: "Density" }), "Compact");
    expect(theme.setTheme).not.toHaveBeenCalled();
    expect(document.documentElement.getAttribute("data-density")).toBeNull();
    const save = within(appearance).getByRole("button", { name: "Save appearance" });
    expect(save).toHaveProperty("disabled", false);
    fireEvent.click(save);
    expect(theme.setTheme).toHaveBeenCalledWith("dark");
    expect(document.documentElement.getAttribute("data-density")).toBe("compact");
    expect(localStorage.getItem("antfarm-data-density")).toBe("compact");
    expect(toast.success).toHaveBeenCalledWith("Appearance saved");
    await waitFor(() => expect(save).toHaveProperty("disabled", true));
  });

  it("shows the theme in use, so the header's control and the page agree", () => {
    theme.theme = "light";
    open("/preferences");
    expect(within(section("Appearance")).getByRole("combobox", { name: "Theme" }).textContent).toBe(
      "Light"
    );
  });

  it("saves the default generator when Save is pressed", () => {
    open("/preferences");
    const defaults = section("Default generator");
    expect(within(defaults).getByTestId("generator").textContent).toBe("server default");
    fireEvent.click(within(defaults).getByRole("button", { name: "Choose a generator" }));
    expect(generator.setDashboardGenerator).not.toHaveBeenCalled();
    fireEvent.click(within(defaults).getByRole("button", { name: "Save generator" }));
    expect(generator.setDashboardGenerator).toHaveBeenCalledWith({
      provider: "openai",
      model: "gpt-test",
    });
    expect(toast.success).toHaveBeenCalledWith("Default generator saved");
  });

  it("saves the API addresses that changed", () => {
    open("/preferences");
    const api = section("API");
    expect(within(api).getByLabelText("Data API URL")).toHaveProperty("value", "/db/v1");
    fireEvent.change(within(api).getByLabelText("Data API URL"), {
      target: { value: " http://localhost:8080/db/v1 " },
    });
    expect(within(api).getByText(/Antfarm reads from the new address at once\./)).toBeTruthy();
    fireEvent.click(within(api).getByRole("button", { name: "Save API addresses" }));
    expect(apiConfig.setApiUrl).toHaveBeenCalledWith(" http://localhost:8080/db/v1 ");
    expect(apiConfig.setInferenceApiUrl).not.toHaveBeenCalled();
    expect(toast.success).toHaveBeenCalledWith("API addresses saved");
  });

  it("holds Save, with the reason, while the data API address is empty", () => {
    open("/preferences");
    const api = section("API");
    fireEvent.change(within(api).getByLabelText("Data API URL"), { target: { value: "" } });
    const save = within(api).getByRole("button", { name: "Save API addresses" });
    expect(save).toHaveProperty("disabled", true);
    expect(within(api).getByText("Enter the data API URL.")).toBeTruthy();
  });

  it("offers to reset the addresses only when they are not the ones Antfarm starts with", () => {
    open("/preferences");
    const reset = within(section("API")).getByRole("button", { name: "Reset API addresses" });
    expect(reset).toHaveProperty("disabled", true);
    expect(screen.getByText("These are the addresses Antfarm starts with.")).toBeTruthy();
    cleanup();

    apiConfig.apiUrl = "http://localhost:8080/db/v1";
    open("/preferences");
    fireEvent.click(within(section("API")).getByRole("button", { name: "Reset API addresses" }));
    expect(apiConfig.resetToDefault).toHaveBeenCalled();
    expect(apiConfig.resetInferenceApiUrl).toHaveBeenCalled();
  });

  it("shows the addresses and says why they cannot change when the server fixes them", () => {
    runtime.config = { apiUrl: "/hosted/db/v1", inferenceApiUrl: "/hosted" };
    Object.assign(apiConfig, { apiUrl: "/hosted/db/v1", inferenceApiUrl: "/hosted" });
    open("/preferences");
    const api = section("API");
    expect(
      within(api).getByText(
        "The server that serves Antfarm sets these addresses, so they cannot be changed here."
      )
    ).toBeTruthy();
    expect(within(api).getByText("/hosted/db/v1")).toBeTruthy();
    expect(within(api).getByText("/hosted")).toBeTruthy();
    expect(within(api).queryByRole("textbox")).toBeNull();
    expect(within(api).queryByRole("button")).toBeNull();
  });

  it("shows a fixed address as a fact and keeps the field for the other", () => {
    runtime.config = { apiUrl: "/hosted/db/v1" };
    apiConfig.apiUrl = "/hosted/db/v1";
    open("/preferences");
    const api = section("API");
    expect(within(api).getByText("/hosted/db/v1")).toBeTruthy();
    expect(within(api).queryByLabelText("Data API URL")).toBeNull();
    fireEvent.change(within(api).getByLabelText("Inference API URL"), {
      target: { value: "http://models:8080" },
    });
    fireEvent.click(within(api).getByRole("button", { name: "Save API addresses" }));
    expect(apiConfig.setInferenceApiUrl).toHaveBeenCalledWith("http://models:8080");
    expect(apiConfig.setApiUrl).not.toHaveBeenCalled();
  });
});
