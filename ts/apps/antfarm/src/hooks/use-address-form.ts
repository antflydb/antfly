import { useEffect, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";

/** A request this visit ran: the address it wrote, and the form it ran from. */
interface Submitted<Form> {
  key: string;
  form: Form;
}

/**
 * The form of a workbench whose address holds the choices of the request that
 * was run. The address holds only what is safe to share: structured choices
 * and a short query. A text the person wrote or pasted stays in the form, and
 * the request that runs takes it from the form that was run.
 *
 * The form follows the address: arriving at another request, by a link or the
 * back button, shows that request. The chosen view stays in the address
 * beside the request.
 */
export function useAddressForm<Form>({
  path,
  read,
  write,
  initial,
  shown = [],
  strip = [],
}: {
  /** The address of the page with no request in it. */
  path: string;
  /**
   * The request the address holds, or null when it holds none. `held` is the
   * form whose texts complete it, since the address never holds them: the
   * form that was run, or the form shown when the page opens. Without it
   * (null), a request that needs a text is not whole, and null is given.
   */
  read: (params: URLSearchParams, held: Form | null) => Form | null;
  /** The address of a form. It never holds a text the person wrote or pasted. */
  write: (form: Form) => URLSearchParams;
  initial: () => Form;
  /**
   * Address parameters that choose what is shown of a result, as the view
   * does: the part of a result in several. They are not part of the request,
   * and they stay when the view changes.
   */
  shown?: string[];
  /**
   * Address parameters an older address held and this one never does, such
   * as a request's text. They are not read, and are taken out of the address
   * when the page opens with them.
   */
  strip?: string[];
}) {
  const [params] = useSearchParams();
  const navigate = useNavigate();
  const shownNames = shown.join(" ");
  const addressKey = useMemo(() => {
    const request = new URLSearchParams(params);
    request.delete("view");
    for (const name of shownNames.split(" ")) if (name) request.delete(name);
    return request.toString();
  }, [params, shownNames]);
  const [submitted, setSubmitted] = useState<Submitted<Form> | null>(null);
  const live = submitted !== null && submitted.key === addressKey;
  // A request runs only once the person runs it in this visit. Arriving from
  // a link, a reload or the history fills the form in and sends nothing.
  // biome-ignore lint/correctness/useExhaustiveDependencies: the request is read again only when its part of the address, or the form that was run, changes
  const ran = useMemo(
    () => (live ? read(params, submitted.form) : null),
    [addressKey, live, submitted]
  );
  const [form, setForm] = useState<Form>(() => read(params, initial()) ?? initial());
  // The address this page wrote itself holds what is already shown.
  const written = useRef(addressKey);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the form follows the address, and nothing else
  useEffect(() => {
    if (written.current === addressKey) return;
    written.current = addressKey;
    setSubmitted(null);
    setForm((shownForm) => read(params, shownForm) ?? initial());
  }, [addressKey]);

  // An address that holds what it never should, such as an older link with a
  // request's text in it, loses it, and nothing in it is read.
  const stripNames = strip.join(" ");
  // biome-ignore lint/correctness/useExhaustiveDependencies: only the names are compared
  useEffect(() => {
    const names = stripNames.split(" ").filter(Boolean);
    if (!names.some((name) => params.has(name))) return;
    const next = new URLSearchParams(params);
    for (const name of names) next.delete(name);
    const text = next.toString();
    const request = new URLSearchParams(next);
    request.delete("view");
    for (const name of shownNames.split(" ")) if (name) request.delete(name);
    written.current = request.toString();
    navigate(text ? `${path}?${text}` : path, { replace: true, preventScrollReset: true });
  }, [params, stripNames]);

  const view = params.get("view");
  const href = (request: string, chosen: string | null) => {
    const next = new URLSearchParams(request);
    if (chosen) next.set("view", chosen);
    for (const name of shown) {
      const value = params.get(name);
      if (value !== null) next.set(name, value);
    }
    const text = next.toString();
    return text ? `${path}?${text}` : path;
  };

  return {
    params,
    form,
    setForm,
    /** The request the person ran in this visit, or null when there is none to show. */
    ran,
    /**
     * Runs what the form holds: the address takes the request's choices, and
     * the request runs with the form's texts. The same request is asked
     * again. A page with steps gives the address of the step it runs, and the
     * form it runs when that is not the form shown. True when the request
     * changed, so it runs by itself.
     */
    submit: (refetch: () => void, address?: URLSearchParams, running?: Form): boolean => {
      const runForm = running ?? form;
      const key = (address ?? write(runForm)).toString();
      const next = read(new URLSearchParams(key), runForm);
      if (ran !== null && key === addressKey && JSON.stringify(next) === JSON.stringify(ran)) {
        if (!live) setSubmitted({ key, form: runForm });
        refetch();
        return false;
      }
      setSubmitted({ key, form: runForm });
      if (key !== addressKey) {
        written.current = key;
        navigate(href(key, view), { preventScrollReset: true });
      }
      return true;
    },
    /** Empties the form and the address. */
    reset: () => {
      written.current = "";
      setSubmitted(null);
      setForm(initial());
      navigate(path, { preventScrollReset: true });
    },
    /** The address of this request drawn in a view. The first view is not named. */
    viewHref: (chosen: string, first: string) => href(addressKey, chosen === first ? null : chosen),
    /** The address of this request with one of the `shown` parameters set, or left out when null. */
    shownHref: (name: string, value: string | null) => {
      const next = new URLSearchParams(params);
      if (value === null) next.delete(name);
      else next.set(name, value);
      const text = next.toString();
      return text ? `${path}?${text}` : path;
    },
  };
}
