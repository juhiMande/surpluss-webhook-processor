import type { ReactNode } from 'react';

export const metadata = { title: 'Webhook Processor · Operations' };

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en">
      <body
        style={{
          fontFamily: 'system-ui, -apple-system, Segoe UI, sans-serif',
          margin: 0,
          padding: '20px 28px',
          color: '#1d1d1f',
        }}
      >
        {children}
      </body>
    </html>
  );
}
