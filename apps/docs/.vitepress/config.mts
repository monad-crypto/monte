import { withMermaid } from "vitepress-plugin-mermaid";

export default withMermaid({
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
          { text: "Quickstart", link: "/quickstart" },
          { text: "System Overview", link: "/architecture/overview" },
          { text: "Quant Workflow", link: "/quant-workflow" },
          { text: "Glossary", link: "/glossary" },
          { text: "Interactive Signal Viewer Demo ↗", link: "/demo/", target: "_self" },
        ],
      },
      {
        text: "Concepts",
        items: [
          { text: "Market Data", link: "/concepts/market-data" },
          { text: "Timestamps", link: "/concepts/timestamps" },
          { text: "Signals", link: "/concepts/signals" },
          { text: "Signal Callbacks", link: "/concepts/signal-callbacks" },
          { text: "Strategies", link: "/concepts/strategies/" },
          { text: "Strategy Config", link: "/concepts/strategies/config" },
          { text: "Actors", link: "/concepts/actors/" },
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
        items: [
          { text: "Sample Signals", link: "/core-workflow/signal-sampling" },
          { text: "Signal Viewer", link: "/core-workflow/signal-viewer" },
          { text: "Fit a Model", link: "/core-workflow/fitting-a-model" },
          { text: "Build a Strategy & Simulate", link: "/core-workflow/build-a-strategy" },
          { text: "Post-Trade Analysis", link: "/core-workflow/post-trade-analysis" },
          { text: "Write a New Signal", link: "/core-workflow/writing-a-new-signal" },
          { text: "Signal Library", link: "/core-workflow/signal-library" },
          { text: "Feed Replay", link: "/core-workflow/feed-replay" },
          { text: "Profiling", link: "/core-workflow/profiling" },
          { text: "Testing", link: "/core-workflow/testing" },
        ],
      },
      {
        text: "Venues",
        items: [
          { text: "Market Data by Venue", link: "/venues/market-data/" },
          { text: "Order Entry by Venue", link: "/venues/order-entry/" },
        ],
      },
      {
        text: "Production & Operations",
        items: [
          { text: "Host Roles", link: "/operations/host-roles" },
          { text: "Deployment", link: "/operations/deployment" },
          { text: "NATS Server", link: "/operations/nats-server" },
          { text: "Users & Permissions", link: "/operations/users-and-permissions" },
          { text: "Live Recording Setup", link: "/operations/recorder-setup/" },
          { text: "Data Backfill", link: "/operations/data-backfill/" },
          { text: "Data Dashboard", link: "/operations/dashboard" },
          { text: "Running Live Strategies", link: "/operations/live-strategies" },
          { text: "LiveViewer", link: "/core-workflow/live-viewer/" },
        ],
      },
      {
        text: "Internals & Reference",
        items: [
          { text: "Recording", link: "/architecture/recording" },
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
