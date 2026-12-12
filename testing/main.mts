import {chat} from './chat.mts'

// @ts-expect-error
const TOKEN = process.env.SAIL_API_KEY

console.log(await chat(
    'http://localhost:9090/v1', 
    TOKEN,
    "deepseek-flash",
    // "deepseek-flash-balanced",
    // "deepseek-flash-flex",
    // "deepseek-flash-flex+deepseek-flash-security",
    // "glm-latest",
    // "glm-latest-balanced",
    // "glm-latest-flex",
    'Hellooo'
))
