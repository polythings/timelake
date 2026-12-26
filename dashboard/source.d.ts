// Files of the repository that docs pages show, imported as text (next.config.ts, `turbopack.rules`).
declare module "*.py" {
  const text: string
  export default text
}
declare module "*/Dockerfile" {
  const text: string
  export default text
}
