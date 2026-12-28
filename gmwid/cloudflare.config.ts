import { defineConfig } from "cf/config";

export default defineConfig({
	worker: {
		name: "gmwid",
		compatibilityDate: "2026-04-01",
		domains: [
			"gmwid.geomermaids.com",
		],
	},
});
