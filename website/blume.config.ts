import { defineConfig } from "blume";
import { orama } from "blume/search";

export default defineConfig({
  title: "message-layer",
  description: "Headless messaging and coordination layer for humans, agents and apps.",
  deployment: {
    site: "https://message-layer.dev",
  },
  logo: {
    image: "/logo.svg",
    text: "message-layer",
  },
  content: {
    root: "docs",
  },
  theme: {
    accent: "teal",
    radius: "md",
    mode: "system",
    toggle: true,
    fonts: {
      display: "geist",
      body: "inter",
      mono: "geist-mono",
    },
  },
  search: orama(),
  navigation: {
    tabs: [
      { label: "Guides", path: "/" },
      { label: "SDK", path: "/sdk" },
      { label: "API Reference", path: "/reference" },
      { label: "Plugins", path: "/plugins" },
    ],
    actions: [
      { label: "GitHub", href: "https://github.com/neon-solutions/message-layer" },
    ],
  },
  markdown: {
    code: {
      icons: true,
      theme: {
        light: "github-light",
        dark: "github-dark",
      },
    },
  },
  agents: {
    llmsTxt: true,
  },
  seo: {
    og: { enabled: true },
    sitemap: true,
    robots: true,
    structuredData: true,
  },
  github: {
    owner: "neon-solutions",
    repo: "message-layer",
    branch: "main",
    dir: "website",
  },
  footer: {
    copyright: "MIT License - message-layer",
    links: [
      { label: "Quickstart", href: "/quickstart" },
      { label: "TypeScript SDK", href: "/sdk" },
      { label: "HTTP API", href: "/reference" },
      { label: "Plugins", href: "/plugins" },
    ],
  },
});
