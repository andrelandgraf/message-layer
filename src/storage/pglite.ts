export { createPgliteDatabase } from "../db.js";

export type PgliteStorageDescriptor = {
  readonly adapter: "pglite";
  readonly path: string;
};

export const pglite = (path = "memory://default"): PgliteStorageDescriptor => ({
  adapter: "pglite",
  path,
});
