"use strict"

module.exports = function (RED) {
    function readPropertyNode(config) {
        RED.nodes.createNode(this, config)
        let node = this
        let consumedThing
        let subscription

        this.status({})

        if (!config.thing) {
            this.status({ fill: "red", shape: "dot", text: "Error: Thing undefined" })
            return
        } else if (!config.property) {
            this.status({
                fill: "red",
                shape: "dot",
                text: "Error: Choose a property",
            })
            return
        }

        const thingNode = RED.nodes.getNode(config.thing)
        thingNode.addUpdateTDListener(async (_consumedThing) => {
            if (subscription) {
                // Stop if already subscribed
                await subscription.stop()
            }
            subscription = undefined
            consumedThing = _consumedThing
            if (config.observe === false) {
                return
            }
            // Repeat until observeProperty succeeds.
            while (true) {
                try {
                    await new Promise((resolve, reject) => {
                        consumedThing
                            .observeProperty(
                                config.property,
                                async (resp) => {
                                    if (resp) {
                                        let payload
                                        try {
                                            payload = await resp.value()
                                        } catch (err) {
                                            node.error(`[error] failed to get property change. err: ${err.toString()}`)
                                            console.error(`[error] failed to get property change. err:`, err)
                                        }
                                        node.send({ payload, topic: config.topic })
                                    }
                                    node.status({
                                        fill: "green",
                                        shape: "dot",
                                        text: "Subscribed",
                                    })
                                },
                                (err) => {
                                    node.error(`[error] property observe error. error: ${err.toString()}`)
                                    console.error(`[error] property observe error. error: `, err)
                                    node.status({
                                        fill: "red",
                                        shape: "ring",
                                        text: "Observe error",
                                    })
                                    reject(err)
                                }
                            )
                            .then((sub) => {
                                subscription = sub
                                node.status({
                                    fill: "green",
                                    shape: "dot",
                                    text: "connected",
                                })
                            })
                            .catch(reject)
                    });
                } catch (err) {
                    console.warn("[warn] property observe error. try again. error: " + err)
                    node.status({
                        fill: "red",
                        shape: "ring",
                        text: "Observe error",
                    })
                }
                if (subscription) {
                    await subscription.stop()
                }
                await new Promise((resolve) => setTimeout(resolve, 1000))
            }
        })

        node.on("input", async (msg, send, done) => {
            if (!consumedThing) {
                node.error("[error] consumedThing is not defined.")
                done("consumedThing is not defined.")
                return
            }
            const uriVariables = config.uriVariables ? JSON.parse(config.uriVariables) : undefined
            consumedThing
                .readProperty(config.property, { uriVariables: uriVariables })
                .then(async (resp) => {
                    let payload = null
                    try {
                        payload = await resp.value()
                    } catch (err) {
                        console.error(`[error] failed to get value. name: ${config.property}, error: `, err.toString())
                        done(`[error] failed to get value. name: ${config.property}, error: ${err.toString()}`)
                    }
                    msg.payload = payload
                    msg.topic = config.topic
                    node.send(msg)
                    node.status({
                        fill: "green",
                        shape: "dot",
                        text: "connected",
                    })
                    done()
                })
                .catch((err) => {
                    node.warn(err)
                    node.status({
                        fill: "red",
                        shape: "ring",
                        text: "Response error",
                    })
                    console.error(err)
                    done(err)
                })
        })

        node.on("close", async function (removed, done) {
            if (subscription) {
                // Stop if already subscribed
                await subscription.stop()
            }
            done()
        })
    }
    RED.nodes.registerType("read-property", readPropertyNode)

    function writePropertyNode(config) {
        RED.nodes.createNode(this, config)
        let node = this
        let consumedThing

        this.status({})

        if (!config.thing) {
            this.status({ fill: "red", shape: "dot", text: "Error: Thing undefined" })
            return
        } else if (!config.property) {
            this.status({
                fill: "red",
                shape: "dot",
                text: "Error: Choose a property",
            })
            return
        }

        const thingNode = RED.nodes.getNode(config.thing)
        thingNode.addUpdateTDListener(async (_consumedThing) => {
            consumedThing = _consumedThing
        })

        node.on("input", function (msg, send, done) {
            if (!consumedThing) {
                node.error("[error] consumedThing is not defined.")
                done("consumedThing is not defined.")
                return
            }
            const uriVariables = config.uriVariables ? JSON.parse(config.uriVariables) : undefined
            consumedThing
                .writeProperty(config.property, msg.payload, {
                    uriVariables: uriVariables,
                })
                .then((resp) => {
                    let payload = null
                    if (resp) {
                        payload = resp
                    }
                    msg.payload = payload
                    msg.topic = config.topic
                    node.send(msg)
                    node.status({
                        fill: "green",
                        shape: "dot",
                        text: "connected",
                    })
                    done()
                })
                .catch((err) => {
                    node.warn(err)
                    node.status({
                        fill: "red",
                        shape: "ring",
                        text: err.message,
                    })
                    console.error(err)
                    done(err)
                })
        })

        this.on("close", function (removed, done) {
            if (removed) {
                // This node has been deleted
            } else {
                // This node is being restarted
            }
            done()
        })
    }
    RED.nodes.registerType("write-property", writePropertyNode)
}
