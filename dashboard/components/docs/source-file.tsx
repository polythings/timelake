import { codeToHtml, createCssVariablesTheme } from "shiki"

import { CopyButton } from "@/components/copy-button"

const theme = createCssVariablesTheme({ name: "site" })

/**
 * A file of the repository as a code block, for example code that is tested where it lives. Import its text in the page
 * (`import handler from "@examples/aws-lambda/handler.py"`; next.config.ts lists the types that import as text).
 */
export async function SourceFile({ code, lang }: { code: string; lang: "python" | "docker" }) {
  "use cache"
  const html = await codeToHtml(code.trimEnd(), {
    lang,
    theme,
    // The colors are variables of the site's theme, and the background is the docs' own (`.prose-docs pre`).
    transformers: [{ pre: (node) => void delete node.properties.style }],
  })
  return (
    <div className="group/code relative">
      <div dangerouslySetInnerHTML={{ __html: html }} />
      <CopyButton />
    </div>
  )
}
