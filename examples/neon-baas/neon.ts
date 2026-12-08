import { defineConfig } from "@neon/config/v1";

export default defineConfig({
  auth: true,
  buckets: {
    artifacts: { access: "private" },
    streams: { access: "private" },
  },
  functions: {
    messagelayer: {
      name: "message-layer api",
      source: "src/index.ts",
    },
  },
  preview: {
    realtime: true,
  },
  branch: ({ isDefault }) =>
    isDefault
      ? {}
      : {
          postgres: {
            computeSettings: {
              autoscalingLimitMinCu: 0.25,
              autoscalingLimitMaxCu: 1,
            },
          },
        },
});
