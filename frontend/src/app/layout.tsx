import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "RouteForge | Developer portal",
  description: "Register an organization and get a RouteForge API key.",
};

export default function RootLayout({ children }: LayoutProps<"/">) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
