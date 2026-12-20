import type { Theme } from 'vitepress'
import DefaultTheme from 'vitepress/theme'
import MermaidDiagram from '../components/MermaidDiagram.vue'
import DeliveryPath from '../components/DeliveryPath.vue'
import SchedulerStepper from '../components/SchedulerStepper.vue'
import KafkaCursorStepper from '../components/KafkaCursorStepper.vue'
import './custom.css'

export default {
  extends: DefaultTheme,
  enhanceApp({ app }) {
    app.component('BrokerKitMermaid', MermaidDiagram)
    app.component('BrokerKitDeliveryPath', DeliveryPath)
    app.component('BrokerKitSchedulerStepper', SchedulerStepper)
    app.component('BrokerKitKafkaCursorStepper', KafkaCursorStepper)
  },
} satisfies Theme
