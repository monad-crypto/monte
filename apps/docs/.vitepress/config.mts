import { withMermaid } from "vitepress-plugin-mermaid";

const config = withMermaid({
  title: "Algo Trading",
  description:
    "Open-source Rust & Python market-making framework across CEXs and on-chain order books.",
  srcDir: "./content",
  outDir: "./dist",
  cleanUrls: true,
  ignoreDeadLinks: true,
  markdown: {
    html: false,
  },
  rewrites: {
    "README.md": "index.md",
    "(.*)/README.md": "(.*)/index.md",
  },
  themeConfig: {
    search: {
      provider: "local",
    },
    nav: [
      { text: "Docs", link: "/" },
      { text: "Quickstart", link: "/quickstart" },
      { text: "Architecture", link: "/architecture/overview" },
      { text: "Venues", link: "/venues/market-data/" },
      { text: "Interactive Demo ↗", link: "/demo/", target: "_self" },
    ],
    sidebar: [
      {
        text: "Start Here",
        items: [
          { text: "Overview", link: "/" },
          { text: "Trading Primer (New to Quant?)", link: "/trading-primer" },
          { text: "Quickstart (5-Min Local)", link: "/quickstart" },
          { text: "First Custom Experiment", link: "/core-workflow/first-experiment" },
          { text: "Quant Workflow", link: "/quant-workflow" },
          { text: "System Overview", link: "/architecture/overview" },
          { text: "Glossary", link: "/glossary" },
          { text: "Troubleshooting & FAQ", link: "/troubleshooting" },
          { text: "Interactive Signal Viewer Demo ↗", link: "/demo/", target: "_self" },
        ],
      },
      {
        text: "Core Concepts",
        items: [
          { text: "Market Data", link: "/concepts/market-data" },
          { text: "Signals", link: "/concepts/signals" },
          { text: "Actors", link: "/concepts/actors/" },
          { text: "Strategies", link: "/concepts/strategies/" },
        ],
      },
      {
        text: "Deep Concepts",
        collapsed: true,
        items: [
          { text: "Timestamps", link: "/concepts/timestamps" },
          { text: "Signal Callbacks", link: "/concepts/signal-callbacks" },
          { text: "Strategy Config", link: "/concepts/strategies/config" },
          { text: "Order Management", link: "/concepts/order-management" },
          {
            text: "Execution & Simulator Semantics",
            link: "/concepts/execution-and-simulator-semantics",
          },
          { text: "Simulator Fill Model", link: "/concepts/simulator-fill-model/" },
        ],
      },
      {
        text: "Research Workflow",
        collapsed: true,
        items: [
          { text: "Signal Library", link: "/core-workflow/signal-library" },
          { text: "Sample Signals", link: "/core-workflow/signal-sampling" },
          { text: "Signal Viewer", link: "/core-workflow/signal-viewer" },
          { text: "Fit a Model", link: "/core-workflow/fitting-a-model" },
          { text: "Build a Strategy & Simulate", link: "/core-workflow/build-a-strategy" },
          { text: "Post-Trade Analysis", link: "/core-workflow/post-trade-analysis" },
          { text: "Write a New Signal", link: "/core-workflow/writing-a-new-signal" },
          { text: "Feed Replay", link: "/core-workflow/feed-replay" },
          { text: "Profiling", link: "/core-workflow/profiling" },
          { text: "Testing", link: "/core-workflow/testing" },
        ],
      },
      {
        text: "Venues",
        collapsed: true,
        items: [
          { text: "Market Data by Venue", link: "/venues/market-data/" },
          { text: "Order Entry by Venue", link: "/venues/order-entry/" },
        ],
      },
      {
        text: "Production & Operations",
        collapsed: true,
        items: [
          { text: "Production Setup", link: "/operations/production-setup" },
          { text: "Host Roles", link: "/operations/host-roles" },
          { text: "Deployment", link: "/operations/deployment" },
          { text: "Host Tuning", link: "/operations/host-tuning" },
          { text: "Segment Pipeline & Troubleshooting", link: "/operations/segment-pipeline" },
          { text: "NATS Server", link: "/operations/nats-server" },
          { text: "Users & Permissions", link: "/operations/users-and-permissions" },
          { text: "Live Recording Setup", link: "/operations/recorder-setup/" },
          { text: "Data Backfill", link: "/operations/data-backfill/" },
          { text: "Data Dashboard", link: "/operations/dashboard" },
          { text: "Market Stats", link: "/operations/market-stats" },
          { text: "Running Live Strategies", link: "/operations/live-strategies" },
          { text: "Strategy Repo", link: "/operations/strategy-repo" },
          { text: "LiveViewer", link: "/core-workflow/live-viewer/" },
        ],
      },
      {
        text: "Internals & Reference",
        collapsed: true,
        items: [
          { text: "Recording", link: "/architecture/recording" },
          { text: "Segment Index", link: "/architecture/segment-index" },
          { text: "Market Definitions", link: "/architecture/market-definitions" },
          { text: "Market Data Feeds", link: "/architecture/market-data-feeds" },
          { text: "Feed Validity", link: "/architecture/feed-validity" },
          { text: "Packet Lifecycle", link: "/architecture/packet-lifecycle" },
          { text: "Prod Strategy Architecture", link: "/architecture/prod-strategy-architecture" },
          { text: "Signal Types", link: "/reference/signal-types" },
          { text: "Config Schema", link: "/reference/config-schema" },
          { text: "CLI Commands", link: "/reference/cli-commands" },
          { text: "Instruments", link: "/reference/instruments" },
        ],
      },
    ],
    socialLinks: [
      { icon: "github", link: "https://github.com/monad-crypto/algo-trading" },
    ],
  },
});

// vitepress-plugin-mermaid injects "debug" into optimizeDeps.include even though
// mermaid v11 no longer depends on it, which breaks `vitepress dev`.
if (config.vite?.optimizeDeps?.include) {
  config.vite.optimizeDeps.include = config.vite.optimizeDeps.include.filter(
    (dep: string) => dep !== "debug"
  );
}

export default config;
