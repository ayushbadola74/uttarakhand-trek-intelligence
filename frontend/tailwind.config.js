/** @type {import('tailwindcss').Config} */
export default {
  content: ['./index.html', './src/**/*.{js,jsx,ts,tsx}'],
  theme: {
    extend: {
      colors: {
        alpine: {
          950: '#08181B',
          900: '#0E292D',
          800: '#133C42',
          700: '#145B63',
          600: '#1F7A84',
          100: '#E5F2F3',
          50: '#F2F8F8',
        },
        summit: {
          600: '#B56910',
          500: '#C97A1A',
          100: '#FBEEDB',
        },
      },
      fontFamily: {
        sans: ['Inter', 'system-ui', '-apple-system', 'Segoe UI', 'Roboto', 'sans-serif'],
        display: ['"Plus Jakarta Sans"', 'Inter', 'system-ui', 'sans-serif'],
      },
    },
  },
  plugins: [],
};
