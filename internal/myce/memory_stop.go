package myce

// Workers send the memory-stop header with every memory sample. A queue one
// release back reads it; this queue takes any sample as the report.
const memoryStopHeader = "X-Myce-Memory-Stop"
const memoryStopProtocol = "memory-stop-v1"
const memoryStopSampleAgeHeader = "X-Myce-Memory-Stop-Sample-Age"
