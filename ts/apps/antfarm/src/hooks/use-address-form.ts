import { useEffect, useMemo, useRef, useState } from "react";
import { useNavigate, useSearchParams } from "react-router-dom";

/**
 * The form of a workbench whose address holds the request that was run. The
 * form follows the address: arriving at another request, by a link or the
 * back button, shows that request. The chosen view stays in the address
 * beside the request.
 */
export function useAddressForm<Form>({
  path,
  read,
  write,
  initial,
}: {
  /** The address of the page with no request in it. */
  path: string;
  read: (params: URLSearchParams) => Form | null;
  write: (form: Form) => URLSearchParams;
  initial: () => Form;
}) {
  const [params] = useSearchParams();
  const navigate = useNavigate();
  const addressKey = useMemo(() => {
    const request = new URLSearchParams(params);
    request.delete("view");
    return request.toString();
  }, [params]);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the request is read again only when its part of the address changes
  const ran = useMemo(() => read(params), [addressKey]);
  const [form, setForm] = useState<Form>(() => ran ?? initial());
  // The address this page wrote itself holds what is already shown.
  const written = useRef(addressKey);
  // biome-ignore lint/correctness/useExhaustiveDependencies: the form follows the address, and nothing else
  useEffect(() => {
    if (written.current === addressKey) return;
    written.current = addressKey;
    setForm(ran ?? initial());
  }, [addressKey]);

  const view = params.get("view");
  const href = (request: string, chosen: string | null) => {
    const next = new URLSearchParams(request);
    if (chosen) next.set("view", chosen);
    const text = next.toString();
    return text ? `${path}?${text}` : path;
  };

  return {
    params,
    form,
    setForm,
    /** The request the address holds, or null when it holds none. */
    ran,
    /**
     * Runs what the form holds: the address takes the request, or the same
     * request is asked again. A page with steps gives the address of the step
     * it runs. True when the address changed.
     */
    submit: (refetch: () => void, address?: URLSearchParams): boolean => {
      const key = (address ?? write(form)).toString();
      if (ran && key === addressKey) {
        refetch();
        return false;
      }
      written.current = key;
      navigate(href(key, view), { preventScrollReset: true });
      return true;
    },
    /** Empties the form and the address. */
    reset: () => {
      written.current = "";
      setForm(initial());
      navigate(path, { preventScrollReset: true });
    },
    /** The address of this request drawn in a view. The first view is not named. */
    viewHref: (chosen: string, first: string) => href(addressKey, chosen === first ? null : chosen),
  };
}
