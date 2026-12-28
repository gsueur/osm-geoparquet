import { defineConfig } from "cf/config";

export default defineConfig({
	worker: {
		name: "catalog",
		compatibilityDate: "2026-04-01",
		domains: [
			"catalog.geomermaids.com",
		],
	},
});
