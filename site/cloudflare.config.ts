import { defineConfig } from "cf/config";

export default defineConfig({
	worker: {
		name: "osm-geoparquet",
		compatibilityDate: "2026-04-01",
	},
});
