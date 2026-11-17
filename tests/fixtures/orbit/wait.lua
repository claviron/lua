local orbital = require "claviron.orbit.orbital"
local n = orbital.int(0)
local ok, err = pcall(n.wait, n, n:get())
assert(not ok and tostring(err):find("stopping"))
