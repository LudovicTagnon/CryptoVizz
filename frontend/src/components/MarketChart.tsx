import React, { useEffect, useMemo, useRef } from 'react'
import {
  CandlestickData,
  ColorType,
  HistogramData,
  IChartApi,
  ISeriesApi,
  LineData,
  Time,
  UTCTimestamp,
  createChart,
} from 'lightweight-charts'
import type { Candle, FeaturePoint } from '../types'

type MarketChartProps = {
  candles: Candle[]
  features: FeaturePoint[]
  height?: number
}

const CHART_HEIGHT = 420

const toTimestamp = (value: string): UTCTimestamp => Math.floor(new Date(value).getTime() / 1000) as UTCTimestamp

const buildCandles = (candles: Candle[]): CandlestickData[] =>
  candles.map((candle) => ({
    time: toTimestamp(candle.ts),
    open: candle.o,
    high: candle.h,
    low: candle.l,
    close: candle.c,
  }))

const buildVolumes = (candles: Candle[]): HistogramData[] =>
  candles.map((candle) => {
    const isUp = candle.c >= candle.o
    return {
      time: toTimestamp(candle.ts),
      value: candle.v,
      color: isUp ? '#26a69a' : '#ef5350',
    }
  })

const buildEmaLine = (features: FeaturePoint[]): LineData<Time>[] =>
  features
    .filter((item) => item.ema_20 !== null)
    .map((item) => ({
      time: toTimestamp(item.ts),
      value: item.ema_20 as number,
    }))

const buildVwapLine = (features: FeaturePoint[]): LineData<Time>[] =>
  features
    .filter((item) => item.vwap !== null)
    .map((item) => ({
      time: toTimestamp(item.ts),
      value: item.vwap as number,
    }))

const buildSma = (candles: Candle[], period: number): LineData<Time>[] => {
  const results: LineData<Time>[] = []
  const closes = candles.map((candle) => candle.c)

  for (let index = 0; index < closes.length; index += 1) {
    if (index + 1 < period) {
      continue
    }

    const slice = closes.slice(index + 1 - period, index + 1)
    const average = slice.reduce((sum, value) => sum + value, 0) / period
    results.push({
      time: toTimestamp(candles[index].ts),
      value: Number.isFinite(average) ? average : undefined,
    })
  }

  return results
}

export const MarketChart: React.FC<MarketChartProps> = ({ candles, features, height = CHART_HEIGHT }) => {
  const containerRef = useRef<HTMLDivElement | null>(null)
  const chartRef = useRef<IChartApi | null>(null)
  const candleSeriesRef = useRef<ISeriesApi<'Candlestick'> | null>(null)
  const volumeSeriesRef = useRef<ISeriesApi<'Histogram'> | null>(null)
  const emaSeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const vwapSeriesRef = useRef<ISeriesApi<'Line'> | null>(null)
  const smaSeriesRef = useRef<ISeriesApi<'Line'> | null>(null)

  const candleData = useMemo(() => buildCandles(candles), [candles])
  const volumeData = useMemo(() => buildVolumes(candles), [candles])
  const emaLine = useMemo(() => buildEmaLine(features), [features])
  const vwapLine = useMemo(() => buildVwapLine(features), [features])
  const sma50 = useMemo(() => buildSma(candles, 50), [candles])

  useEffect(() => {
    if (!containerRef.current) {
      return
    }

    const chart = createChart(containerRef.current, {
      width: containerRef.current.clientWidth,
      height,
      layout: {
        background: { type: ColorType.Solid, color: '#101014' },
        textColor: '#d1d4dc',
      },
      grid: {
        vertLines: { color: 'rgba(42, 46, 57, 0.6)' },
        horzLines: { color: 'rgba(42, 46, 57, 0.6)' },
      },
      crosshair: {
        mode: 1,
      },
      rightPriceScale: {
        borderVisible: false,
      },
      timeScale: {
        borderVisible: false,
      },
    })

    const candleSeries = chart.addCandlestickSeries({
      upColor: '#26a69a',
      downColor: '#ef5350',
      borderVisible: false,
      wickUpColor: '#26a69a',
      wickDownColor: '#ef5350',
    })

    const volumeSeries = chart.addHistogramSeries({
      color: '#26a69a',
      priceFormat: { type: 'volume' },
      priceScaleId: '',
      scaleMargins: {
        top: 0.8,
        bottom: 0,
      },
    })

    const emaSeries = chart.addLineSeries({
      color: '#ffd166',
      lineWidth: 2,
      priceLineVisible: false,
      lastValueVisible: false,
    })

    const vwapSeries = chart.addLineSeries({
      color: '#118ab2',
      lineWidth: 2,
      priceLineVisible: false,
      lastValueVisible: false,
    })

    const smaSeries = chart.addLineSeries({
      color: '#ef476f',
      lineWidth: 1,
      priceLineVisible: false,
      lastValueVisible: false,
    })

    chart.priceScale('').applyOptions({
      scaleMargins: { top: 0.85, bottom: 0 },
    })

    chartRef.current = chart
    candleSeriesRef.current = candleSeries
    volumeSeriesRef.current = volumeSeries
    emaSeriesRef.current = emaSeries
    vwapSeriesRef.current = vwapSeries
    smaSeriesRef.current = smaSeries

    let resizeObserver: ResizeObserver | null = null
    let handleWindowResize: (() => void) | null = null

    if (typeof ResizeObserver !== 'undefined') {
      resizeObserver = new ResizeObserver((entries) => {
        for (const entry of entries) {
          if (entry.contentRect.width > 0) {
            chart.applyOptions({ width: entry.contentRect.width })
          }
        }
      })
      resizeObserver.observe(containerRef.current)
    } else {
      handleWindowResize = () => {
        const width = containerRef.current?.clientWidth
        if (width) {
          chart.applyOptions({ width })
        }
      }
      window.addEventListener('resize', handleWindowResize)
    }

    return () => {
      resizeObserver?.disconnect()
      if (handleWindowResize) {
        window.removeEventListener('resize', handleWindowResize)
      }
      chart.remove()
      chartRef.current = null
      candleSeriesRef.current = null
      volumeSeriesRef.current = null
      emaSeriesRef.current = null
      vwapSeriesRef.current = null
      smaSeriesRef.current = null
    }
  }, [height])

  useEffect(() => {
    if (!chartRef.current || !candleSeriesRef.current) {
      return
    }

    candleSeriesRef.current.setData(candleData)
    chartRef.current.timeScale().fitContent()
  }, [candleData])

  useEffect(() => {
    if (!volumeSeriesRef.current) {
      return
    }
    volumeSeriesRef.current.setData(volumeData)
  }, [volumeData])

  useEffect(() => {
    if (!emaSeriesRef.current) {
      return
    }
    emaSeriesRef.current.setData(emaLine)
  }, [emaLine])

  useEffect(() => {
    if (!vwapSeriesRef.current) {
      return
    }
    vwapSeriesRef.current.setData(vwapLine)
  }, [vwapLine])

  useEffect(() => {
    if (!smaSeriesRef.current) {
      return
    }
    smaSeriesRef.current.setData(sma50)
  }, [sma50])

  return <div ref={containerRef} style={{ width: '100%', height }} />
}
