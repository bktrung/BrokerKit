import type { Theme } from 'vitepress'
import DefaultTheme from 'vitepress/theme'
import MermaidDiagram from '../components/MermaidDiagram.vue'
import DeliveryPath from '../components/DeliveryPath.vue'
import SchedulerStepper from '../components/SchedulerStepper.vue'
import './custom.css'

export default {
  extends: DefaultTheme,
  enhanceApp({ app }) {
    app.component('BrokerKitMermaid', MermaidDiagram)
    app.component('BrokerKitDeliveryPath', DeliveryPath)
    app.component('BrokerKitSchedulerStepper', SchedulerStepper)
  },
} satisfies Theme
