import { defineConfig } from "cf/config";

export default defineConfig({
	worker: {
		name: "census",
		compatibilityDate: "2026-04-01",
		domains: [
			"census.geomermaids.com",
		],
	},
});
