import { createRoot } from 'react-dom/client'
import { App } from './App'
import { interceptLinks } from './router'
import './index.css'

interceptLinks()
createRoot(document.getElementById('root')!).render(<App />)
