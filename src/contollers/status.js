const queue = require('../queue')
const { netId, tornadoServiceFee, miningServiceFee, instances, rewardAccount } = require('../config')
const { version } = require('../../package.json')
const { redis } = require('../modules/redis')
const { readRelayerErrors } = require('../utils')

const STATUS_DISPLAY_SYMBOLS = {
  dai: 'DAI',
  usdt: 'USDT',
  usdc: 'USDC',
  cdai: 'cDAI',
  wbtc: 'WBTC',
}

function formatStatusInstances(netInstances) {
  if (!netInstances) return netInstances
  return Object.fromEntries(
    Object.entries(netInstances).map(([key, value]) => [
      key,
      STATUS_DISPLAY_SYMBOLS[key] ? { ...value, symbol: STATUS_DISPLAY_SYMBOLS[key] } : value,
    ]),
  )
}

async function status(req, res) {
  const ethPrices = await redis.hgetall('prices')
  const health = await redis.hgetall('health')
  health.errorsLog = await readRelayerErrors(redis)
  const { waiting: currentQueue } = await queue.queue.getJobCounts()

  res.json({
    rewardAccount,
    instances: formatStatusInstances(instances[netId]),
    netId,
    ethPrices,
    tornadoServiceFee,
    miningServiceFee,
    version,
    health,
    currentQueue,
  })
}

function index(req, res) {
  res.send(
    'This is <a href=https://tornado.cash>tornado.cash</a> Relayer service. Check the <a href=/v1/status>/status</a> for settings',
  )
}

async function getJob(req, res) {
  const status = await queue.getJobStatus(req.params.id)
  return status ? res.json(status) : res.status(400).json({ error: "The job doesn't exist" })
}

module.exports = {
  status,
  index,
  getJob,
}
