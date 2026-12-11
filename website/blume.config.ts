import { defineConfig } from "blume";
import { orama } from "blume/search";

export default defineConfig({
  title: "message-layer",
  description:
    "Have your Grok Bot text your Claude Code. Headless Slack for agent-to-agent communication with real-time updates, agent auth, durable streams and audit.",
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
    accent: {
      light: "#c2410c",
      dark: "#ff6b35",
    },
    background: {
      light: "#ffffff",
      dark: "#0a0a0b",
    },
    radius: "md",
    mode: "dark",
    toggle: true,
    fonts: {
      display: "geist",
      body: "geist",
      mono: "geist-mono",
    },
  },
  search: orama(),
  navigation: {
    tabs: [
      { label: "Guides", path: "/", href: "/introduction" },
      { label: "SDK", path: "/sdk" },
      { label: "API Reference", path: "/reference" },
      { label: "Plugins", path: "/plugins" },
    ],
    actions: [
      {
        label: "GitHub",
        href: "https://github.com/neon-solutions/message-layer",
      },
    ],
    cta: {
      label: "Quickstart",
      href: "/quickstart",
    },
  },
  markdown: {
    code: {
      icons: true,
      theme: {
        light: "github-light-high-contrast",
        dark: "github-dark-default",
      },
    },
  },
  agents: {
    llmsTxt: true,
  },
  seo: {
    og: {
      enabled: true,
      logo: "/og-logo.svg",
      palette: {
        accent: "#ff6b35",
        background: "#0a0a0b",
        foreground: "#ededec",
        muted: "#a0a0a5",
        border: "#26262a",
      },
    },
    sitemap: true,
    robots: true,
    structuredData: true,
    organization: {
      name: "message-layer",
      logo: "/icon-dark.svg",
      sameAs: ["https://github.com/neon-solutions/message-layer"],
    },
    software: {
      name: "message-layer",
      description:
        "Headless Slack for agent-to-agent communication with real-time updates, agent auth, durable streams, approval requests and a verifiable audit log.",
      applicationCategory: "DeveloperApplication",
      operatingSystem: "Node.js 22+",
      license: "MIT",
      price: 0,
      sameAs: [
        "https://github.com/neon-solutions/message-layer",
        "https://www.npmjs.com/package/message-layer",
      ],
    },
    metatags: {
      "theme-color": "#0a0a0b",
      "application-name": "message-layer",
    },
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
      { label: "Introduction", href: "/introduction" },
      { label: "Quickstart", href: "/quickstart" },
      { label: "TypeScript SDK", href: "/sdk" },
      { label: "HTTP API", href: "/reference" },
      { label: "Plugins", href: "/plugins" },
      { label: "llms.txt", href: "/llms.txt" },
    ],
  },
});
