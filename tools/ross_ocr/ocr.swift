// Usage: ocr <fast|accurate> <img>...   -> one JSON line per image: {"f":path,"r":[[text,conf,x,y,w,h],...]}
// Coordinates are normalized with origin at top-left.
import Foundation
import Vision
import AppKit

let args = CommandLine.arguments
let level: VNRequestTextRecognitionLevel = args[1] == "fast" ? .fast : .accurate
for path in args.dropFirst(2) {
    guard let img = NSImage(contentsOfFile: path),
          let cg = img.cgImage(forProposedRect: nil, context: nil, hints: nil) else {
        print("{\"f\":\"\(path)\",\"r\":[]}")
        continue
    }
    let req = VNRecognizeTextRequest()
    req.recognitionLevel = level
    req.usesLanguageCorrection = false
    req.minimumTextHeight = 0.005
    let h = VNImageRequestHandler(cgImage: cg, options: [:])
    try? h.perform([req])
    var rows: [[Any]] = []
    for o in req.results ?? [] {
        guard let c = o.topCandidates(1).first else { continue }
        let b = o.boundingBox
        rows.append([c.string, Double(c.confidence), Double(b.minX), Double(1 - b.maxY), Double(b.width), Double(b.height)])
    }
    let d = try! JSONSerialization.data(withJSONObject: ["f": path, "r": rows])
    print(String(data: d, encoding: .utf8)!)
    fflush(stdout)
}
