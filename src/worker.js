const fs = require('fs')
const MerkleTree = require('@tornado/fixed-merkle-tree')
const { TornadoFeeOracleV4 } = require('@tornado/tornado-oracles')
const { Utils, Controller } = require('@tornado/anonymity-mining')

const swapABI = require('../abis/swap.abi.json')
const miningABI = require('../abis/mining.abi.json')
const tornadoABI = require('../abis/tornadoABI.json')
const tornadoProxyABI = require('../abis/tornadoProxyABI.json')
const { queue } = require('./queue')
const {
  poseidonHash2,
  getInstance,
  isAddress,
  sleep,
  fromWei,
  toBN,
  toWei,
  toChecksumAddress,
  RelayerError,
  logRelayerError,
} = require('./utils')
const { jobType, status } = require('./constants')
const {
  torn,
  netId,
  gasLimits,
  privateKey,
  httpRpcUrl,
  oracleRpcUrl,
  miningServiceFee,
  tornadoServiceFee,
  tornadoGoerliProxy,
  rewardAccount,
} = require('./config')
const resolver = require('./modules/resolver')
const { TxManager } = require('@tornado/tx-manager')
const { redis, redisSubscribe } = require('./modules/redis')
const getWeb3 = require('./modules/web3')

let web3
let currentTx
let currentJob
let tree
let txManager
let controller
let swap
let minerContract
const MAX_WITHDRAWAL_GAS_LIMIT = 2000000

function parseMaxGasPriceConfig() {
  const raw = process.env.MAX_GAS_PRICE
  if (raw === undefined || String(raw).trim() === '') {
    return { gwei: '1000', wei: toBN(toWei('1000', 'gwei')), isExplicit: false }
  }
  const trimmed = String(raw).trim()
  if (!/^\d+(?:\.\d{1,9})?$/.test(trimmed)) {
    throw new RelayerError(`Invalid MAX_GAS_PRICE: ${raw}`, 1)
  }
  const wei = toBN(toWei(trimmed, 'gwei'))
  if (wei.isZero()) {
    throw new RelayerError(`Invalid MAX_GAS_PRICE: ${raw}`, 1)
  }
  return { gwei: trimmed, wei, isExplicit: true }
}

function getBaseFeeReserveBps() {
  const raw = process.env.BASE_FEE_RESERVE_PERCENTAGE
  if (raw === undefined || String(raw).trim() === '') {
    return 2500
  }
  const trimmed = String(raw).trim()
  if (!/^\d+(?:\.\d{1,2})?$/.test(trimmed)) {
    throw new RelayerError(`Invalid BASE_FEE_RESERVE_PERCENTAGE: ${raw}`, 1)
  }
  const [whole, frac = ''] = trimmed.split('.')
  const bps = Number(whole) * 100 + Number(frac.padEnd(2, '0'))
  if (!Number.isSafeInteger(bps) || bps > 1000000) {
    throw new RelayerError(`Invalid BASE_FEE_RESERVE_PERCENTAGE: ${raw}`, 1)
  }
  return bps
}

function parseConfirmationsConfig() {
  const raw = process.env.CONFIRMATIONS
  if (raw === undefined || String(raw).trim() === '') {
    return undefined
  }
  const trimmed = String(raw).trim()
  if (!/^\d+$/.test(trimmed)) {
    throw new RelayerError(`Invalid CONFIRMATIONS: ${raw}`, 1)
  }
  const parsed = Number(trimmed)
  if (!Number.isSafeInteger(parsed)) {
    throw new RelayerError(`Invalid CONFIRMATIONS: ${raw}`, 1)
  }
  return parsed
}

const feeOracle = new TornadoFeeOracleV4(netId, oracleRpcUrl)

async function fetchTree() {
  const elements = await redis.get('tree:elements')
  const convert = (_, val) => (typeof val === 'string' ? toBN(val) : val)
  tree = MerkleTree.deserialize(JSON.parse(elements, convert), poseidonHash2)

  if (currentTx && currentJob && ['MINING_REWARD', 'MINING_WITHDRAW'].includes(currentJob.data.type)) {
    const { proof, args } = currentJob.data
    if (toBN(args.account.inputRoot).eq(toBN(tree.root()))) {
      console.log('Account root is up to date. Skipping Root Update operation...')
      return
    } else {
      console.log('Account root is outdated. Starting Root Update operation...')
    }

    const update = await controller.treeUpdate(args.account.outputCommitment, tree)

    const minerAddress = await resolver.resolve(torn.miningV2.address)
    const instance = new web3.eth.Contract(miningABI, minerAddress)
    const data =
      currentJob.data.type === 'MINING_REWARD'
        ? instance.methods.reward(proof, args, update.proof, update.args).encodeABI()
        : instance.methods.withdraw(proof, args, update.proof, update.args).encodeABI()
    await currentTx.replace({
      to: minerAddress,
      data,
    })
    console.log('replaced pending tx')
  }
}

async function start() {
  try {
    await clearErrors()
    web3 = getWeb3()
    const maxGasPriceConfig = parseMaxGasPriceConfig()
    const confirmations = parseConfirmationsConfig()
    getBaseFeeReserveBps()
    const txManagerConfig = {
      THROW_ON_REVERT: false,
      ...(confirmations !== undefined ? { CONFIRMATIONS: confirmations } : {}),
      ...(maxGasPriceConfig.isExplicit ? { MAX_GAS_PRICE: maxGasPriceConfig.gwei } : {}),
    }
    txManager = new TxManager({
      privateKey,
      rpcUrl: httpRpcUrl,
      config: txManagerConfig,
      gasPriceOracleConfig: { chainId: netId },
    })
    swap = new web3.eth.Contract(swapABI, await resolver.resolve(torn.rewardSwap.address))
    minerContract = new web3.eth.Contract(miningABI, await resolver.resolve(torn.miningV2.address))
    redisSubscribe.subscribe('treeUpdate', fetchTree)
    await fetchTree()
    const provingKeys = {
      treeUpdateCircuit: require('../keys/TreeUpdate.json'),
      treeUpdateProvingKey: fs.readFileSync('./keys/TreeUpdate_proving_key.bin').buffer,
    }
    controller = new Controller({ provingKeys })
    await controller.init()
    queue.process(processJob)
    console.log('Worker started')
  } catch (e) {
    await logRelayerError(redis, e)
    console.error('error on start worker', e.message)
    process.exit(1)
  }
}

function checkFee({ data }, feeCheckOptions = {}) {
  if (data.type === jobType.TORNADO_WITHDRAW) {
    return checkTornadoFee(data, feeCheckOptions)
  }
  return checkMiningFee(data)
}

async function checkTornadoFee({ args, contract }, feeCheckOptions = {}) {
  const { currency, amount, decimals } = getInstance(contract)
  const [userProvidedFee, refund] = [args[4], args[5]]

  const ethPrice = await redis.hget('prices', currency)
  if (
    (netId === 1 || netId === 5) &&
    currency.toLowerCase() !== 'eth' &&
    (!ethPrice || toBN(ethPrice).isZero())
  ) {
    throw new RelayerError('Unable to fetch token price', 0)
  }
  const feeCheckTx = {}
  if (Number.isSafeInteger(feeCheckOptions.estimatedGasLimit) && feeCheckOptions.estimatedGasLimit > 0) {
    feeCheckTx.estimatedGasLimit = feeCheckOptions.estimatedGasLimit
  }
  if (feeCheckOptions.gasPriceOverride) {
    feeCheckTx.gasPriceOverride = feeCheckOptions.gasPriceOverride
  }
  const relayerEstimatedFee = await feeOracle.calculateWithdrawalFeeViaRelayer(
    'relayer_withdrawal_check_v4',
    feeCheckTx,
    tornadoServiceFee,
    currency,
    amount,
    decimals,
    refund,
    ethPrice,
  )
  if (toBN(relayerEstimatedFee).gt(toBN(userProvidedFee))) {
    throw new RelayerError(
      'Provided fee is not enough. Probably it is a Gas Price spike, try to resubmit.',
      0,
    )
  }
}

async function checkMiningFee({ args }) {
  const gasPrice = await feeOracle.getGasPrice()
  const ethPrice = await redis.hget('prices', 'torn')
  const isMiningReward = currentJob.data.type === jobType.MINING_REWARD
  const providedFee = isMiningReward ? toBN(args.fee) : toBN(args.extData.fee)

  const expense = toBN(gasPrice).mul(toBN(gasLimits[currentJob.data.type]))
  const expenseInTorn = expense.mul(toBN(1e18)).div(toBN(ethPrice))
  // todo make aggregator for ethPrices and rewardSwap data
  const balance = await swap.methods.tornVirtualBalance().call()
  const poolWeight = await swap.methods.poolWeight().call()
  const expenseInPoints = Utils.reverseTornadoFormula({ balance, tokens: expenseInTorn, poolWeight })
  /* eslint-disable */
  const serviceFeePercent = isMiningReward
    ? toBN(0)
    : toBN(args.amount)
        .sub(providedFee) // args.amount includes fee
        .mul(toBN(parseInt(miningServiceFee * 1e10)))
        .div(toBN(1e10 * 100))
  /* eslint-enable */
  const desiredFee = expenseInPoints.add(serviceFeePercent) // in points
  console.log(
    'user provided fee, desired fee, serviceFeePercent',
    providedFee.toString(),
    desiredFee.toString(),
    serviceFeePercent.toString(),
  )
  if (toBN(providedFee).lt(desiredFee)) {
    throw new RelayerError('Provided fee is not enough. Probably it is a Gas Price spike, try to resubmit.')
  }
}

async function getProxyContract() {
  let proxyAddress
  if (netId === 5) {
    proxyAddress = tornadoGoerliProxy
  } else {
    proxyAddress = await resolver.resolve(torn.tornadoRouter.address)
  }
  const contract = new web3.eth.Contract(tornadoProxyABI, proxyAddress)

  return {
    contract,
    isOldProxy: checkOldProxy(proxyAddress),
  }
}

function checkOldProxy(address) {
  const OLD_PROXY = '0x905b63Fff465B9fFBF41DeA908CEb12478ec7601'
  return toChecksumAddress(address) === toChecksumAddress(OLD_PROXY)
}

async function checkRecipient({ data }) {
  // Checks only for default withdrawals
  if (data.type !== jobType.TORNADO_WITHDRAW) return

  const recipient = data.args[2]
  if (!isAddress(recipient)) throw new Error('Recipient address is invalid')

  const addressCode = await web3.eth.getCode(toChecksumAddress(recipient))
  if (addressCode !== '0x') throw new Error('Recipient cannot be a smart-contract, only EOA')
}

async function getTxObject({ data }) {
  if (data.type === jobType.TORNADO_WITHDRAW) {
    let { contract, isOldProxy } = await getProxyContract()

    let calldata = contract.methods.withdraw(data.contract, data.proof, ...data.args).encodeABI()

    if (isOldProxy && getInstance(data.contract).currency !== 'eth') {
      contract = new web3.eth.Contract(tornadoABI, data.contract)
      calldata = contract.methods.withdraw(data.proof, ...data.args).encodeABI()
    }

    const incompleteTx = {
      value: data.args[5],
      to: contract._address,
      data: calldata,
    }
    const [gasPriceParams, gasLimit] = await Promise.all([
      feeOracle.getGasPriceParams(),
      feeOracle.getGasLimit(incompleteTx, 'relayer_withdrawal'),
    ])
    const { wei: maxGasPriceWei } = parseMaxGasPriceConfig()
    const txGasFields = { gasLimit }
    let quoteGasPrice = null
    if (netId === 1 && gasPriceParams.maxFeePerGas && gasPriceParams.maxPriorityFeePerGas) {
      const priority = toBN(gasPriceParams.maxPriorityFeePerGas)
      const rawMaxFee = toBN(gasPriceParams.maxFeePerGas)
      const baseFee = rawMaxFee.gt(priority) ? rawMaxFee.sub(priority) : toBN(0)
      if (baseFee.gt(maxGasPriceWei)) {
        throw new RelayerError(
          `Current base fee ${fromWei(baseFee, 'gwei')} gwei exceeds MAX_GAS_PRICE ${fromWei(
            maxGasPriceWei,
            'gwei',
          )} gwei`,
          0,
        )
      }
      const reserveBps = getBaseFeeReserveBps()
      const bufferedMaxFee = baseFee
        .muln(10000 + reserveBps)
        .divn(10000)
        .add(priority)
      const cappedMaxFee = bufferedMaxFee.gt(maxGasPriceWei) ? maxGasPriceWei : bufferedMaxFee
      const cappedPriority = priority.gt(cappedMaxFee) ? cappedMaxFee : priority
      const cappedQuote = rawMaxFee.gt(maxGasPriceWei) ? maxGasPriceWei : rawMaxFee
      txGasFields.type = 2
      txGasFields.maxFeePerGas = '0x' + cappedMaxFee.toString(16)
      txGasFields.maxPriorityFeePerGas = '0x' + cappedPriority.toString(16)
      quoteGasPrice = cappedQuote.gtn(0) ? '0x' + cappedQuote.toString(16) : null
    } else if (gasPriceParams.gasPrice || gasPriceParams.maxFeePerGas) {
      const legacyPrice = toBN(gasPriceParams.gasPrice || gasPriceParams.maxFeePerGas)
      const cappedLegacy = legacyPrice.gt(maxGasPriceWei) ? maxGasPriceWei : legacyPrice
      txGasFields.gasPrice = '0x' + cappedLegacy.toString(16)
      quoteGasPrice = cappedLegacy.gtn(0) ? '0x' + cappedLegacy.toString(16) : null
    }

    return {
      tx: Object.assign(txGasFields, incompleteTx),
      quoteGasPrice,
    }
  } else {
    const method = data.type === jobType.MINING_REWARD ? 'reward' : 'withdraw'
    const calldata = minerContract.methods[method](data.proof, data.args).encodeABI()
    return {
      tx: {
        to: minerContract._address,
        data: calldata,
        gasLimit: gasLimits[data.type],
      },
      quoteGasPrice: null,
    }
  }
}

async function isOutdatedTreeRevert(receipt, currentTx) {
  try {
    await web3.eth.call(currentTx.tx, receipt.blockNumber)
    console.log('Simulated call successful')
    return false
  } catch (e) {
    console.log('Decoded revert reason:', e.message)
    return (
      e.message.indexOf('Outdated account merkle root') !== -1 ||
      e.message.indexOf('Outdated tree update merkle root') !== -1
    )
  }
}

async function processJob(job) {
  try {
    if (!jobType[job.data.type]) {
      throw new RelayerError(`Unknown job type: ${job.data.type}`)
    }
    currentJob = job
    await updateStatus(status.ACCEPTED)
    console.log(`Start processing a new ${job.data.type} job #${job.id}`)
    await submitTx(job)
  } catch (e) {
    console.error('processJob', e.message)
    await updateStatus(status.FAILED)
    throw new RelayerError(e.message)
  }
}

async function checkRevert(tx) {
  try {
    const txToEstimate = {
      from: (txManager && txManager.address) || rewardAccount,
      to: tx.to,
      data: tx.data,
    }
    if (tx.value !== undefined) {
      txToEstimate.value = tx.value
    }
    return await web3.eth.estimateGas(txToEstimate)
  } catch (e) {
    console.error('checkRevert estimateGas failed:', e.message)
    throw new Error('Estimation error: transaction will possibly be reverted')
  }
}

async function submitTx(job, retry = 0) {
  await checkRecipient(job)
  let tx
  let withdrawalQuoteGasPrice = null
  if (job.data.type === jobType.TORNADO_WITHDRAW) {
    const prepared = await getTxObject(job)
    tx = prepared.tx
    withdrawalQuoteGasPrice = prepared.quoteGasPrice
    await checkFee(
      job,
      netId === 1 && withdrawalQuoteGasPrice ? { gasPriceOverride: withdrawalQuoteGasPrice } : {},
    )
  } else {
    await checkFee(job)
    const prepared = await getTxObject(job)
    tx = prepared.tx
  }
  const estimatedGas = await checkRevert(tx)
  if (job.data.type === jobType.TORNADO_WITHDRAW && netId === 1) {
    if (estimatedGas > MAX_WITHDRAWAL_GAS_LIMIT) {
      throw new RelayerError(`Estimated gas ${estimatedGas} exceeds max ${MAX_WITHDRAWAL_GAS_LIMIT}`, 0)
    }
    const baseCheckGas = await feeOracle.getGasLimit({}, 'relayer_withdrawal_check_v4')
    if (Math.floor((estimatedGas * 75) / 100) > baseCheckGas) {
      await checkTornadoFee(job.data, {
        estimatedGasLimit: estimatedGas,
        gasPriceOverride: withdrawalQuoteGasPrice,
      })
    }
    const targetGasLimit = Math.min(
      Math.max(Math.ceil(estimatedGas * 1.2), tx.gasLimit || 1000000),
      MAX_WITHDRAWAL_GAS_LIMIT,
    )
    tx.gasLimit = targetGasLimit
  }
  currentTx = await txManager.createTx(tx)

  if (job.data.type !== jobType.TORNADO_WITHDRAW) {
    await fetchTree()
  }

  try {
    const receipt = await currentTx
      .send()
      .on('transactionHash', txHash => {
        updateTxHash(txHash)
        updateStatus(status.SENT)
      })
      .on('mined', receipt => {
        console.log('Mined in block', receipt.blockNumber)
        updateStatus(status.MINED)
      })
      .on('confirmations', updateConfirmations)

    if (receipt.status === 1) {
      await updateStatus(status.CONFIRMED)
    } else {
      if (job.data.type !== jobType.TORNADO_WITHDRAW && (await isOutdatedTreeRevert(receipt, currentTx))) {
        if (retry < 3) {
          await updateStatus(status.RESUBMITTED)
          await submitTx(job, retry + 1)
        } else {
          throw new RelayerError('Tree update retry limit exceeded')
        }
      } else {
        throw new RelayerError('Submitted transaction failed')
      }
    }
  } catch (e) {
    // todo this could result in duplicated error logs
    // todo handle a case where account tree is still not up to date (wait and retry)?
    if (
      job.data.type !== jobType.TORNADO_WITHDRAW &&
      (e.message.indexOf('Outdated account merkle root') !== -1 ||
        e.message.indexOf('Outdated tree update merkle root') !== -1)
    ) {
      if (retry < 5) {
        await sleep(3000)
        console.log('Tree is still not up to date, resubmitting')
        await submitTx(job, retry + 1)
      } else {
        throw new RelayerError('Tree update retry limit exceeded')
      }
    } else {
      throw new RelayerError(`Revert by smart contract ${e.message}`)
    }
  }
}

async function updateTxHash(txHash) {
  console.log(`A new successfully sent tx ${txHash}`)
  currentJob.data.txHash = txHash
  await currentJob.update(currentJob.data)
}

async function updateConfirmations(confirmations) {
  console.log(`Confirmations count ${confirmations}`)
  currentJob.data.confirmations = confirmations
  await currentJob.update(currentJob.data)
}

async function updateStatus(status) {
  console.log(`Job status updated ${status}`)
  currentJob.data.status = status
  await currentJob.update(currentJob.data)
}

async function clearErrors() {
  console.log('Errors list cleared')
  await redis.del('errors')
}

start()
