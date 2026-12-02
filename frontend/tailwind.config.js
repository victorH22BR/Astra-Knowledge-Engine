/** @type {import('tailwindcss').Config} */
export default {
  content: ["./index.html", "./src/**/*.{ts,tsx}"],
  theme: {
    extend: {
      colors: {
        ink: "#17212b",
        muted: "#66737f",
        canvas: "#f7f8fa",
        accent: "#326b62",
      },
      boxShadow: {
        card: "0 2px 12px rgba(23, 33, 43, 0.045)",
      },
    },
  },
  plugins: [],
};
