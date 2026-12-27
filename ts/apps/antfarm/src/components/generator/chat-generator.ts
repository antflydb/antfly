import type { GeneratorConfig } from "@antfly/sdk";

export function getChatRequestGenerator(generator: GeneratorConfig | null): GeneratorConfig | null {
  switch (generator?.provider) {
    case "openrouter":
      return {
        ...generator,
        url: generator.url ?? "https://openrouter.ai/api/v1",
        // biome-ignore lint/suspicious/noTemplateCurlyInString: Server-side secret reference.
        api_key: generator.api_key ?? "${secret:openrouter.api_key}",
      };
    case "trustedrouter":
      return {
        ...generator,
        url: generator.url ?? "https://api.trustedrouter.com/v1",
        // biome-ignore lint/suspicious/noTemplateCurlyInString: Server-side secret reference.
        api_key: generator.api_key ?? "${secret:trustedrouter.api_key}",
      };
    default:
      return generator;
  }
}
