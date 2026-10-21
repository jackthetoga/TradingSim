// Usage: ocrroi <scale> <x,y,w,h;x,y,w,h;...> <img>...
// Crops each region (normalized, top-left origin), upscales by <scale>, OCRs it.
// Prints one JSON line per image: {"f":path,"r":[[region_index,text,conf,x,y,w,h],...]} with x,y,w,h normalized
// to the full frame (top-left origin).
import Foundation
import Vision
import AppKit
import CoreImage

let args = CommandLine.arguments
let scale = CGFloat(Double(args[1])!)
let regions: [CGRect] = args[2].split(separator: ";").map { s in
    let v = s.split(separator: ",").map { CGFloat(Double($0)!) }
    return CGRect(x: v[0], y: v[1], width: v[2], height: v[3])
}
let ctx = CIContext(options: [.useSoftwareRenderer: false])
for path in args.dropFirst(3) {
    guard let img = NSImage(contentsOfFile: path),
          let cg = img.cgImage(forProposedRect: nil, context: nil, hints: nil) else {
        print("{\"f\":\"\(path)\",\"r\":[]}")
        continue
    }
    let W = CGFloat(cg.width), H = CGFloat(cg.height)
    var rows: [[Any]] = []
    for (ri, r) in regions.enumerated() {
        let px = CGRect(x: r.minX * W, y: r.minY * H, width: r.width * W, height: r.height * H).integral
        guard let crop = cg.cropping(to: px) else { continue }
        var input = crop
        if scale != 1 {
            let ci = CIImage(cgImage: crop).transformed(by: CGAffineTransform(scaleX: scale, y: scale))
            let f = CIFilter(name: "CILanczosScaleTransform")!
            f.setValue(CIImage(cgImage: crop), forKey: kCIInputImageKey)
            f.setValue(scale, forKey: kCIInputScaleKey)
            f.setValue(1.0, forKey: kCIInputAspectRatioKey)
            let out = f.outputImage ?? ci
            if let c2 = ctx.createCGImage(out, from: out.extent) { input = c2 }
        }
        let req = VNRecognizeTextRequest()
        req.recognitionLevel = .accurate
        req.usesLanguageCorrection = false
        let h = VNImageRequestHandler(cgImage: input, options: [:])
        try? h.perform([req])
        for o in req.results ?? [] {
            guard let c = o.topCandidates(1).first else { continue }
            let b = o.boundingBox
            let x = r.minX + b.minX * r.width
            let y = r.minY + (1 - b.maxY) * r.height
            rows.append([ri, c.string, Double(c.confidence), Double(x), Double(y), Double(b.width * r.width), Double(b.height * r.height)])
        }
    }
    let d = try! JSONSerialization.data(withJSONObject: ["f": path, "r": rows])
    print(String(data: d, encoding: .utf8)!)
    fflush(stdout)
}
