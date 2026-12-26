<template>
  <div class="brokerkit-intro">
    <div class="brokerkit-intro__frame">
      <iframe :src="withBase('/intro.html')" title="BrokerKit in 33 seconds, an animation you can pause and step through" loading="lazy" />
    </div>
  </div>
</template>

<script setup lang="ts">
import { withBase } from 'vitepress'
</script>

<style scoped>
/* The same width and margins as the feature cards below it. */
.brokerkit-intro {
  max-width: 1280px;
  margin: 0 auto 48px;
  padding: 0 24px;
}

@media (min-width: 640px) {
  .brokerkit-intro {
    padding: 0 48px;
  }
}

@media (min-width: 960px) {
  .brokerkit-intro {
    padding: 0 64px;
  }
}

/* The picture is 16:9; the extra height is the player's control bar. */
.brokerkit-intro__frame {
  position: relative;
  padding-bottom: calc(56.25% + 50px);
}

.brokerkit-intro iframe {
  position: absolute;
  inset: 0;
  width: 100%;
  height: 100%;
  border: 1px solid var(--vp-c-divider);
  border-radius: 12px;
  background: #0d0f14;
}
</style>
